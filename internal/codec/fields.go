package codec

import "github.com/zeebo/xxh3"

// Fields keeps the visibility clock and the field clocks for one row.
// When they coincide, many rows can share one immutable set of names.
type Fields struct {
	Existence Stamp
	set       *fieldSet
}

type fieldSet struct {
	small  []fieldStamp
	wide   map[string]Stamp
	shared bool
	base   *fieldSet // immutable names inherited by a sparse set of overrides
}

type fieldStamp struct {
	name  string
	stamp Stamp
}

const smallLimit = 8

// NewFields reserves space for n stamps. The zero value is ready to use.
func NewFields(n int) Fields {
	var f Fields
	f.Reserve(n)
	return f
}

// Reserve preallocates storage for an empty row.
func (f *Fields) Reserve(n int) {
	switch {
	case n == 0, f.set != nil:
		return
	case n > smallLimit:
		f.set = &fieldSet{wide: make(map[string]Stamp, n)}
	default:
		f.set = &fieldSet{small: make([]fieldStamp, 0, n)}
	}
}

// layout returns the shared names, either directly or under private overrides.
func (f Fields) layout() *fieldSet {
	if f.set == nil || f.set.shared {
		return f.set
	}
	return f.set.base
}

// Len returns the number of stamped fields.
func (f Fields) Len() int {
	set := f.set
	if set == nil {
		return 0
	}
	if set.base != nil {
		set = set.base
	}
	return len(set.small) + len(set.wide)
}

// Get reports the latest stamp for name and whether the field is present.
func (f Fields) Get(name string) (Stamp, bool) {
	if f.set == nil {
		return Stamp{}, false
	}
	if !f.set.shared {
		if s, ok := f.set.lookup(name); ok || f.set.base == nil {
			return s, ok
		}
	}
	if _, ok := f.layout().lookup(name); ok {
		return f.Existence, true
	}
	return Stamp{}, false
}

func (f *fieldSet) lookup(name string) (Stamp, bool) {
	for i := range f.small {
		if f.small[i].name == name {
			return f.small[i].stamp, true
		}
	}
	if f.wide == nil {
		return Stamp{}, false
	}
	s, ok := f.wide[name]
	return s, ok
}

// Accepts reports whether an incoming field value would win a merge.
func (f Fields) Accepts(name string, s Stamp) bool {
	old, ok := f.Get(name)
	return !ok || s.Newer(old)
}

// SetExistence preserves all previous field clocks on delete or restore.
func (f *Fields) SetExistence(s Stamp) {
	if f.layout() != nil {
		f.Detach()
	}
	f.Existence = s
}

// Detach copies the clocks so later edits cannot mutate a shared snapshot.
func (f *Fields) Detach() {
	next := NewFields(f.Len())
	for name, s := range f.All {
		next.Advance(name, s)
	}
	f.set = next.set
}

// Advance keeps the newest stamp for each field. The caller owns the row.
func (f *Fields) Advance(name string, s Stamp) {
	if f.set == nil {
		f.set = &fieldSet{small: []fieldStamp{{name, s}}}
		return
	}
	if base := f.layout(); base != nil {
		old, ok := f.Get(name)
		switch {
		case !ok:
			f.Detach()
		case !s.Newer(old):
			return
		case f.set.shared:
			f.set = &fieldSet{base: base}
		}
	}
	f.set.advance(name, s)
}

func (f *fieldSet) advance(name string, s Stamp) {
	for i := range f.small {
		if f.small[i].name == name {
			if s.Newer(f.small[i].stamp) {
				f.small[i].stamp = s
			}
			return
		}
	}
	switch {
	case f.wide != nil:
		if old, ok := f.wide[name]; ok && !s.Newer(old) {
			return
		}
	case len(f.small) < smallLimit:
		f.small = append(f.small, fieldStamp{name, s})
		return
	default:
		f.wide = make(map[string]Stamp, smallLimit+1)
		for _, v := range f.small {
			f.wide[v.name] = v.stamp
		}
		f.small = nil
	}
	f.wide[name] = s
}

// All yields each field and its stamp in unspecified order.
func (f Fields) All(yield func(string, Stamp) bool) {
	if f.set == nil {
		return
	}
	if base := f.layout(); base != nil {
		base.all(func(name string, _ Stamp) bool {
			if !f.set.shared {
				if s, ok := f.set.lookup(name); ok {
					return yield(name, s)
				}
			}
			return yield(name, f.Existence)
		})
		return
	}
	f.set.all(yield)
}

func (f *fieldSet) all(yield func(string, Stamp) bool) {
	for _, v := range f.small {
		if !yield(v.name, v.stamp) {
			return
		}
	}
	for name, s := range f.wide {
		if !yield(name, s) {
			return
		}
	}
}

// Layouts interns common sets of field names within a table or decode.
// Its bounded cache is owned by the writer. Records retain their own pointers.
type Layouts struct {
	slots [16]*fieldSet
	spare *fieldSet
}

// Start constructs fresh fields using scratch space from a previous match.
func (l *Layouts) Start(clock Stamp, n int) Fields {
	f := Fields{Existence: clock}
	p := l.spare
	switch {
	case n == 0:
		return f
	case p != nil && n <= cap(p.small):
		p.small = p.small[:0]
	case p != nil && p.wide != nil && n > smallLimit:
		clear(p.wide)
	default:
		f.Reserve(n)
		return f
	}
	f.set, l.spare = p, nil
	return f
}

// Share finishes a fresh set. The hash only selects a cache slot. Equal
// counts and exact name checks prevent collisions from aliasing two layouts.
func (l *Layouts) Share(f *Fields) {
	if f.set == nil || f.layout() != nil {
		return
	}
	var hash uint64
	changed := 0
	for name, s := range f.set.all {
		if s != f.Existence {
			changed++
		}
		hash ^= xxh3.HashString(name)
	}
	if changed == f.Len() {
		return
	}
	slot := &l.slots[hash%uint64(len(l.slots))]
	prev := Fields{set: *slot}
	if !prev.sameNames(*f) {
		if changed == 0 {
			f.set.shared = true
			*slot = f.set
		}
		return
	}
	l.spare = f.set
	if changed == 0 {
		f.set = prev.set
		return
	}
	next := NewFields(changed)
	for name, s := range f.set.all {
		if s != f.Existence {
			next.Advance(name, s)
		}
	}
	next.set.base = prev.set
	f.set = next.set
}

func (f Fields) sameNames(other Fields) bool {
	if f.Len() != other.Len() {
		return false
	}
	for name := range other.set.all {
		if _, ok := f.Get(name); !ok {
			return false
		}
	}
	return true
}

// FieldColumn stores the clocks for a packed block. Rows with the same
// immutable layout, writer and logical counter need only their physical time.
// Zero marks a private entry. Persisted physical times are always positive.
type FieldColumn struct {
	common  Fields
	times   []int64
	private map[uint32]Fields
	dense   []Fields
}

// NewFieldColumn reserves one clock per slot.
func NewFieldColumn(n int) FieldColumn {
	return FieldColumn{times: make([]int64, n)}
}

// At reconstructs the exact visibility and field clocks.
func (c *FieldColumn) At(slot uint32) Fields {
	if c.dense != nil {
		return c.dense[slot]
	}
	if t := c.times[slot]; t > 0 {
		f := c.common
		f.Existence.Physical = t
		return f
	}
	return c.private[slot]
}

// Set installs or clears a slot. Mixed blocks switch to ordinary fields
// before the exception map costs more than a dense array.
func (c *FieldColumn) Set(slot uint32, f Fields) {
	switch t := f.Existence.Physical; {
	case c.dense != nil:
		c.dense[slot] = f
		return
	case f == (Fields{}):
		c.times[slot] = 0
		delete(c.private, slot)
		return
	case t > 0 && (f.set == nil || f.set.shared):
		if c.common.Existence.Physical == 0 {
			c.common = f
		}
		match := c.common
		match.Existence.Physical = t
		if f == match {
			c.times[slot] = t
			delete(c.private, slot)
			return
		}
	}
	if c.private == nil {
		c.private = make(map[uint32]Fields)
	}
	c.times[slot] = 0
	c.private[slot] = f
	if len(c.private)*8 > len(c.times) {
		all := make([]Fields, len(c.times))
		for i := range all {
			all[i] = c.At(uint32(i))
		}
		*c = FieldColumn{dense: all}
	}
}
