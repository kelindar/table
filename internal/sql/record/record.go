package record

import (
	"cmp"
	"context"
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/heap"
	"github.com/kelindar/table/internal/simd"
	"github.com/kelindar/table/internal/sql/limit"
	ast "github.com/rqlite/sql"
)

const (
	textKind    = "text"
	integerKind = "integer"
	numberKind  = "number"
	booleanKind = "boolean"
	vectorKind  = "vector"
	blobKind    = "blob"
)

// Reusable checks formatted AST text, where identifiers and strings use
// doubled quotes. Only unquoted question marks consume positional arguments.
func Reusable(text string) bool {
	if !strings.Contains(text, "?") {
		return true
	}
	for {
		i := strings.IndexAny(text, `?"'`)
		if i < 0 || text[i] == '?' {
			return i < 0
		}
		// Escaped quotes delimit adjacent quoted spans.
		_, text, _ = strings.Cut(text[i+1:], text[i:i+1])
	}
}

type Expression struct {
	Name, Kind string
	Read       func(*table.RowReader) any
	Number     func(*table.RowReader) (float64, bool)
	Integer    func(*table.RowReader) (int64, bool)
}

// Box preserves SQL NULL when adapting a typed reader to database/sql.
func Box[T any](v T, ok bool) any {
	if !ok {
		return nil
	}
	return v
}

// Value reads the result for database/sql, boxing numbers only at output.
func (f Expression) Value(row *table.RowReader) any {
	switch {
	case f.Integer != nil:
		return Box(f.Integer(row))
	case f.Number != nil:
		return Box(f.Number(row))
	default:
		return f.Read(row)
	}
}

// NumericTarget keeps the original operand for mixed comparisons when
// converting it to the column type would lose precision.
func (f Expression) NumericTarget(value any) (i int64, r float64, exact bool) {
	switch n := value.(type) {
	case int64:
		return n, float64(n), f.Integer != nil || codec.ExactReal(n)
	case float64:
		return int64(n), n, f.Number != nil || codec.ExactInteger(n)
	}
	return 0, 0, false
}

// Missing tests SQL NULL without materializing text, vectors or numbers.
func (f Expression) Missing(r *table.RowReader) bool {
	switch {
	case f.Kind == vectorKind && f.Name != "":
		_, ok := r.Get[simd.Packed](f.Name)
		return !ok
	case f.Number != nil || f.Integer != nil || f.BorrowedKey() || f.Name == "_id":
		return !f.Borrow(r).Valid
	default:
		return f.Read(r) == nil
	}
}

// Each slot has a fixed SQL type. Keep numbers unboxed and use comparable
// keys so NULLs group together and an empty string stays distinct from NULL.
type Value struct {
	Int   int64
	Real  float64
	Text  string
	Valid bool
	Tag   byte
}

// KeySet tracks distinct scalar values. A duplicate never consumes budget.
type KeySet map[Value]struct{}

// Add reserves space for a new key and reports whether it was inserted.
func (s *KeySet) Add(v Value, m *limit.Meter) (bool, error) {
	if _, seen := (*s)[v]; seen {
		return false, nil
	}
	if err := m.Key(len(*s)+1, int64(48+len(v.Text))); err != nil {
		return false, err
	}
	if *s == nil {
		*s = make(KeySet)
	}
	(*s)[v] = struct{}{}
	return true, nil
}

// KeyBytes charges each buffered value and the bytes it references.
func KeyBytes(key []Value) int64 {
	size := int64(40 * len(key))
	for _, v := range key {
		size += int64(len(v.Text))
	}
	return size
}

// ScanKey holds a predicate value until the next row. A short-circuited
// predicate leaves Name empty, so grouping and sorting read the field normally.
type ScanKey struct {
	Name  string
	Value Value
}

// Text reads the shared column once, including when its value is NULL.
func (k *ScanKey) Text(r *table.RowReader, name string) (string, bool) {
	if k.Name == "" {
		k.Name = name
		k.Value.Text, k.Value.Valid = Text(r, name)
	}
	return k.Value.Text, k.Value.Valid
}

// Borrow reuses the predicate value only for the same stored column.
func (k *ScanKey) Borrow(f *Expression, row *table.RowReader) Value {
	if k != nil && k.Name != "" && k.Name == f.Name {
		return k.Value
	}
	return f.Borrow(row)
}

// Text borrows a column for a predicate. The synthetic row ID is always present.
func Text(r *table.RowReader, name string) (string, bool) {
	if name == "_id" {
		return r.ID(), true
	}
	return r.BorrowText(name)
}

// DirectText identifies fields that can borrow their bytes from a row.
func (f Expression) DirectText() bool {
	return f.Kind == textKind && f.Name != "" && f.Name != "_id"
}

// DirectBlob identifies a stored BLOB that can borrow the row buffer.
func (f Expression) DirectBlob() bool { return f.Kind == blobKind && f.Name != "" }

// BorrowedKey reports whether a sort or group key needs saving past Reset.
func (f Expression) BorrowedKey() bool {
	return f.DirectText() || f.DirectBlob()
}

func ReadValue(f Expression, r *table.RowReader) Value {
	if f.DirectText() {
		s, ok := r.Get[string](f.Name)
		return Value{Text: s, Valid: ok}
	}
	v := f.Borrow(r)
	if f.DirectBlob() {
		v.Text = strings.Clone(v.Text)
	}
	return v
}

// Borrow keeps direct text and blobs valid until the next reader reset. Sorting and
// grouping only need to own strings that survive their cutoff or lookup.
func (f *Expression) Borrow(r *table.RowReader) Value {
	switch {
	case f.Number != nil:
		n, ok := f.Number(r)
		return Value{Real: n, Valid: ok}
	case f.Integer != nil:
		n, ok := f.Integer(r)
		return Value{Int: n, Valid: ok}
	case f.DirectBlob():
		if raw, ok := r.Get[codec.Blob](f.Name); ok {
			return Value{Text: codec.Borrow(raw.Bytes), Tag: BlobTag, Valid: true}
		}
		return Value{}
	case f.Kind == textKind && f.Name != "":
		s, ok := Text(r, f.Name)
		return Value{Text: s, Valid: ok}
	}
	return ScalarValue(f.Read(r))
}

const (
	IntegerTag byte = iota + 1
	RealTag
	BooleanTag
	TextTag
	DateTag
	BlobTag
	VectorTag
)

func ScalarValue(x any) Value {
	v := Value{Valid: true}
	switch x := x.(type) {
	case nil:
		return Value{}
	case int64:
		v.Tag = IntegerTag
		v.Int = x
	case float64:
		v.Tag = RealTag
		v.Real = x
	case bool:
		v.Tag = BooleanTag
		if x {
			v.Int = 1
		}
	case time.Time:
		v.Tag = DateTag
		// SQL expressions can produce dates outside the UnixNano range.
		v.Int, v.Real = x.Unix(), float64(x.Nanosecond())
	case string:
		v.Tag = TextTag
		v.Text = x
	case []byte:
		v.Tag = BlobTag
		v.Text = string(x)
	case []float32:
		v.Tag = VectorTag
		buf := make([]byte, 0, len(x)*4)
		for _, n := range x {
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(n))
		}
		v.Text = string(buf)
	}
	return v
}

// Direct text columns omit the tag. Blobs and vectors also use the Text
// slot, but their bytes must never go through Unicode case folding.
func (v *Value) foldText(nocase bool) bool {
	return nocase && (v.Tag == 0 || v.Tag == TextTag)
}

// Key compares integral reals with integers without rounding large integers.
// Keep the original value for projection, including its type and spelling.
func (v Value) Key(fold bool) Value {
	if v.Tag == RealTag && codec.ExactInteger(v.Real) {
		return Value{Valid: true, Int: int64(v.Real), Tag: IntegerTag}
	}
	if v.foldText(fold) {
		v.Text = strings.ToLower(v.Text)
	}
	return v
}

// AppendKey delimits each component of a group or set key, including NULL.
func (v Value) AppendKey(buf []byte, fold bool) []byte {
	if !v.Valid {
		return append(buf, 0)
	}
	if v.Tag == RealTag || fold {
		v = v.Key(fold)
	}
	// The high bit marks a nonzero real. Both signs of zero are omitted.
	tag := v.Tag + 1
	if v.Real != 0 {
		buf = binary.LittleEndian.AppendUint64(append(buf, tag|0x80), math.Float64bits(v.Real))
	} else {
		buf = append(buf, tag)
	}
	buf = binary.AppendVarint(buf, v.Int)
	buf = binary.AppendUvarint(buf, uint64(len(v.Text)))
	return append(buf, v.Text...)
}

func (v Value) Result(kind string) any {
	if !v.Valid {
		return nil
	}
	if kind == "scalar" {
		kind = [...]string{"null", integerKind, numberKind, booleanKind, textKind, "date", blobKind, vectorKind}[v.Tag]
	}
	switch kind {
	case integerKind:
		return v.Int
	case numberKind:
		return v.Real
	case booleanKind:
		return v.Int != 0
	case "date":
		return time.Unix(v.Int, int64(v.Real)).UTC()
	case textKind:
		return v.Text
	case blobKind, "json":
		return []byte(v.Text)
	case vectorKind:
		vec := make([]float32, len(v.Text)/4)
		for i := range vec {
			vec[i] = math.Float32frombits(binary.LittleEndian.Uint32([]byte(v.Text[i*4 : i*4+4])))
		}
		return vec
	}
	return nil
}

// Append common scalar cells directly into the group's growing buffer.
func (v Value) AppendJSON(dst []byte, kind string) ([]byte, error) {
	if !v.Valid {
		return append(dst, "null"...), nil
	}
	switch kind {
	case textKind:
		return jsontext.AppendQuote(dst, v.Text)
	case integerKind:
		return strconv.AppendInt(dst, v.Int, 10), nil
	case numberKind:
		return strconv.AppendFloat(dst, v.Real, 'g', -1, 64), nil
	case booleanKind:
		return strconv.AppendBool(dst, v.Int != 0), nil
	case "json":
		return append(dst, v.Text...), nil
	}
	data, err := json.Marshal(v.Result(kind))
	return append(dst, data...), err
}

func (out *Result) AppendRow(row *table.RowReader, fields []Expression) {
	out.Values = slices.Grow(out.Values, len(fields))
	for _, f := range fields {
		out.Values = append(out.Values, f.Value(row))
	}
}

// Direction applies only to non-NULL values. An explicit NULLS clause
// overrides the default independently for every ORDER BY term.
type Direction struct {
	Desc, NullsLast, NoCase bool
}

// Resolve binds the direction, collation and optional output position of
// an ordering term. Only SELECT supplies output columns for aliases and positions.
func (d *Direction) Resolve(term *ast.OrderingTerm, columns []string, collations Collations, source *Result) (ast.Expr, int, error) {
	d.Desc = term.Desc.IsValid()
	d.NullsLast = term.NullsLast.IsValid() || d.Desc && !term.NullsFirst.IsValid()
	x, fold, err := SortExpr(term.X, nil)
	if err != nil {
		return nil, -1, err
	}
	pos := -1
	if columns != nil {
		pos, err = Position(x, len(columns))
		if id, ok := x.(*ast.Ident); ok {
			pos = slices.Index(columns, id.Name)
		}
	}
	switch {
	case fold == 0 && pos >= 0:
		fold = collations.At(pos)
	case fold == 0:
		fold = source.ColumnCollation(x)
	}
	d.NoCase = fold == expr.NoCase
	return x, pos, err
}

// missing compares a pair with at least one NULL.
func (d Direction) Missing(aValid, bValid bool) int {
	if aValid == bValid {
		return 0
	}
	if aValid == d.NullsLast {
		return -1
	}
	return 1
}

// Compare orders two keys without copying their scalar and text fields.
func (d Direction) Compare(a, b *Value) int {
	if !a.Valid || !b.Valid {
		return d.Missing(a.Valid, b.Valid)
	}
	if d.Desc {
		a, b = b, a
	}
	// JSON scalar expressions can mix types within one column.
	switch {
	case a.Tag == IntegerTag && b.Tag == RealTag:
		return expr.CompareReal(a.Int, b.Real)
	case b.Tag == IntegerTag && a.Tag == RealTag:
		return -expr.CompareReal(b.Int, a.Real)
	case a.Tag != b.Tag:
		return cmp.Compare(a.Tag, b.Tag)
	case a.Int != b.Int:
		return cmp.Compare(a.Int, b.Int)
	case a.Real != b.Real:
		return cmp.Compare(a.Real, b.Real)
	case a.foldText(d.NoCase):
		return expr.CompareNoCase(a.Text, b.Text)
	}
	return strings.Compare(a.Text, b.Text)
}

type SortField struct {
	Expression
	Direction
}

// Order stores each tuple contiguously so sorting only moves row indices.
type Order []SortField

// Binder resolves expressions against one source relation.
type Binder interface {
	Source() *Result
	Expr(context.Context, ast.Expr) (Expression, error)
}

// Bind uses the same key layout for SELECT, windows and ordered aggregates.
// Only SELECT resolves output aliases and positions. Return the output
// position of the last sort key so SELECT can reuse its computed value.
func (o *Order) Bind(ctx context.Context, b Binder, spec *ast.WindowDefinition, out *Result, fields []Expression) (int, error) {
	parts := len(spec.Partitions)
	width := parts + len(spec.OrderingTerms)
	*o = slices.Grow((*o)[:0], width)[:width]
	index := -1
	for i := range *o {
		var term ast.OrderingTerm
		if i < parts {
			term.X = spec.Partitions[i]
		} else {
			term = *spec.OrderingTerms[i-parts]
		}
		f := &(*o)[i]
		x, pos, err := f.Resolve(&term, out.Columns, out.Collations, b.Source())
		if err != nil {
			return -1, err
		}
		index = pos
		if pos >= 0 {
			f.Expression = fields[pos]
		} else if f.Expression, err = b.Expr(ctx, x); err != nil {
			return -1, err
		}
		switch {
		case f.Kind == vectorKind && fields == nil:
			return -1, fmt.Errorf("cannot order vectors")
		case fields != nil && f.NoCase && f.Kind != textKind:
			return -1, fmt.Errorf("NOCASE requires text")
		case f.Kind == vectorKind:
			return -1, fmt.Errorf("cannot sort vectors directly")
		}
	}
	return index, nil
}

// Append evaluates one row into the flat key buffer.
func (o Order) Append(keys []Value, row *table.RowReader) []Value {
	keys = slices.Grow(keys, len(o))
	for i := range o {
		keys = append(keys, ReadValue(o[i].Expression, row))
	}
	return keys
}

// Compare two tuples starting at offsets a and b. Callers decide how to break ties.
func (o Order) Compare(keys []Value, a, b int) int {
	for i := range o {
		if c := o[i].Compare(&keys[a+i], &keys[b+i]); c != 0 {
			return c
		}
	}
	return 0
}

// Top keeps up to Limit winners and one scratch slot. The caller fills
// Next and compares it with Ranks[0] when full, before retaining the row.
type Top[T any] struct {
	Ranks []T
	Next  T
	Limit int
}

// Push accepts Next. While filling, use spare for the next candidate.
// Once full, the displaced root supplies that slot instead.
func (t *Top[T]) Push(spare T, compare func(T, T) int) {
	worse := func(i, j int) bool { return compare(t.Ranks[i], t.Ranks[j]) > 0 }
	if len(t.Ranks) == t.Limit {
		t.Next, t.Ranks[0] = t.Ranks[0], t.Next
		heap.Down(t.Ranks, 0, worse)
		return
	}
	t.Ranks = append(t.Ranks, t.Next)
	t.Next = spare
	if len(t.Ranks) == t.Limit {
		heap.Init(t.Ranks, worse)
	}
}

// Page orders only retained candidates and skips sorting empty pages.
func (t *Top[T]) Page(m *limit.Meter, offset, limit int, compare func(T, T) int) []T {
	if offset >= len(t.Ranks) {
		return nil
	}
	Sort(m, t.Ranks, compare)
	return t.Ranks[offset : offset+min(limit, len(t.Ranks)-offset)]
}

// Sort accumulates the cost of every ordering stage in a verbose plan.
func Sort[T any](m *limit.Meter, rows []T, compare func(T, T) int) {
	if start := m.Start(); !start.IsZero() {
		defer func() {
			m.Sorted += len(rows)
			m.SortTime += time.Since(start)
		}()
	}
	slices.SortFunc(rows, compare)
}

// Columns allocates names and kinds together, with independent append capacity.
func Columns(width int) (names, kinds []string) {
	meta := make([]string, 2*width)
	return meta[:0:width], meta[width:width]
}

// ColumnName resolves an output name without formatting aliased expressions.
func ColumnName(col *ast.ResultColumn, name string) string {
	if col.Alias != nil {
		return col.Alias.Name
	}
	if name != "" {
		return name
	}
	if id, ok := col.Expr.(*ast.Ident); ok {
		return id.Name
	}
	return col.Expr.String()
}

// Result owns all values and holds no locks.
type Result struct {
	Collations Collations
	Columns    []string
	Kinds      []string
	Values     []any // Row-major, with len(Columns) entries per row.
	Affected   int64
	Next       func([]driver.Value) error
	Cursor     driver.Rows // Reusable driver storage, initialized by Statement.Rows.
	Release    func()
}

type Predicate func(*table.RowReader) bool

func Position(x ast.Expr, width int) (int, error) {
	if unary, ok := x.(*ast.UnaryExpr); ok {
		if _, literal := unary.X.(*ast.NumberLit); literal {
			switch unary.Op {
			case ast.PLUS:
				x = unary.X
			case ast.MINUS:
				return -1, fmt.Errorf("negative column position")
			}
		}
	}
	n, ok := x.(*ast.NumberLit)
	if !ok || strings.ContainsAny(n.Value, ".eE") {
		return -1, nil
	}
	v, err := strconv.Atoi(n.Value)
	if err != nil || v < 1 || v > width {
		return -1, fmt.Errorf("column position %s outside 1..%d", n.Value, width)
	}
	return v - 1, nil
}

// Collations is nil for a projection with no explicit collations.
type Collations []expr.Collation

// At returns zero if the projection has no explicit collation.
func (c Collations) At(i int) expr.Collation {
	if c == nil {
		return 0
	}
	return c[i]
}

// Set allocates the projection metadata only for an explicit collation.
func (c *Collations) Set(i, width int, value expr.Collation) {
	if value == 0 {
		return
	}
	if *c == nil {
		*c = make(Collations, width)
	}
	(*c)[i] = value
}

// ColumnCollation returns the inherited comparison rule of a derived column.
func (out *Result) ColumnCollation(x ast.Expr) expr.Collation {
	if out == nil || out.Collations == nil {
		return 0
	}
	if id, ok := expr.Unparen(x).(*ast.Ident); ok {
		if i := slices.Index(out.Columns, id.Name); i >= 0 {
			return out.Collations[i]
		}
	}
	return 0
}

// SortExpr separates an explicit collation from its operand. Parentheses
// around a COLLATE clause do not change which comparison it applies to.
func SortExpr(x ast.Expr, r *Result) (ast.Expr, expr.Collation, error) {
	inner := expr.Unparen(x)
	if n, ok := inner.(*ast.CollateExpr); ok {
		c, err := expr.ParseCollation(n.Collation.Name.Name)
		return n.X, c, err
	}
	return x, r.ColumnCollation(inner), nil
}
