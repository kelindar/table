package sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"math"
	"reflect"
	"testing"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/require"
)

func TestStreamLimit(t *testing.T) {
	calls := 0
	next := func() bool { calls++; return true }
	f := record.Expression{Read: func(*table.RowReader) any { return int64(calls) }}
	stream := rowStream{binder: &binder{reader: new(table.RowReader)}, next: next, fields: []record.Expression{f}, limit: 1, offset: 2}
	read := stream.rows(t.Context())
	require.Zero(t, calls)
	dest := make([]driver.Value, 1)
	require.NoError(t, read(dest))
	require.Equal(t, int64(3), dest[0])
	require.ErrorIs(t, read(dest), io.EOF)
	require.Equal(t, 3, calls)
}

func TestWideProjection(t *testing.T) {
	fields := make([]record.Expression, 8)
	for i, name := range []string{"a", "b", "c", "_id", "e", "f", "g", "h"} {
		fields[i].Name = name
	}
	require.Zero(t, planScan(fields, "a"), "wide ordered reads use the index projection")
	scan := planScan(fields, "")
	require.NotNil(t, scan.wide)
	require.Equal(t, -1, scan.wide["_id"])
	next := func() bool { return true }
	stream := rowStream{binder: &binder{reader: new(table.RowReader)}, next: next, fields: fields, limit: 1, scan: scan}
	read := stream.rows(t.Context())
	dest := make([]driver.Value, len(fields))
	require.NoError(t, read(dest))
	require.Equal(t, "", dest[3])
	require.ErrorIs(t, read(dest), io.EOF)
	for _, field := range []record.Expression{{Name: "_id"}, {Name: "e"}, {Name: "x", Kind: "json"}, {Name: "cosine_distance"}, {}} {
		fields[0] = field
		require.Zero(t, planScan(fields, ""))
	}
}

// Keep both cursors live while one expression fails. A subsequent execution
// may reuse either cursor's compiled readers.
func TestStreamErrors(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE counter (n INTEGER)")
	mustRun(t, e, "INSERT INTO counter(n) VALUES(1)")
	s := mustPrepare(t, "SELECT n+? FROM counter")
	open := func(delta int64) Result {
		out, err := s.Run(t.Context(), e, []driver.NamedValue{{Value: delta}}, true)
		require.NoError(t, err)
		require.NotNil(t, out.Next)
		require.NotNil(t, out.Release)
		return out
	}
	bad, good := open(math.MaxInt64), open(2)
	row := make([]driver.Value, 1)
	require.ErrorContains(t, bad.Next(row), "overflow")
	require.NoError(t, good.Next(row))
	require.Equal(t, int64(3), row[0])
	good.Release()
	bad.Release()
	next := open(3)
	defer next.Release()
	require.NoError(t, next.Next(row))
	require.Equal(t, int64(4), row[0])
}

func TestProjectionIsolation(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE readings(n INTEGER)")
	mustRun(t, e, "INSERT INTO readings(n) VALUES (1),(2),(3)")
	stmt := mustPrepare(t, "SELECT n,n*10 AS scaled FROM readings WHERE n=?")
	require.True(t, stmt.CacheProjection)
	// Keep multiple streams open on the same statement and consume them in reverse order.
	for range 3 {
		t.Run("read", func(t *testing.T) {
			t.Parallel()
			var cursors []driver.Rows
			for i := int64(1); i <= 3; i++ {
				out, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: i}}, true)
				require.NoError(t, err)
				rows := stmt.Rows(out)
				require.IsType(t, &driverRows{}, rows)
				require.Same(t, out.Cursor, rows)
				cursors = append(cursors, rows)
			}
			for i := len(cursors) - 1; i >= 0; i-- {
				out := cursors[i]
				dst := make([]driver.Value, 2)
				require.NoError(t, out.Next(dst))
				require.Equal(t, []driver.Value{int64(i + 1), int64(i+1) * 10}, dst)
				require.ErrorIs(t, out.Next(dst), io.EOF)
				require.NoError(t, out.Close())
			}
		})
	}
}

func TestStreamBlob(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE files(n INTEGER, data BLOB)")
	ins := mustParse(t, "INSERT INTO files(n,data) VALUES (1,?),(2,?),(4,?),(5,?),(6,?),(7,?)")
	_, err := ins.Run(t.Context(), e, []driver.NamedValue{{Value: []byte("ab")}, {Value: []byte("cd")}, {Value: []byte{}}, {Value: []byte("efg")}, {Value: []byte{}}, {Value: []byte("hi")}}, false)
	require.NoError(t, err)
	mustRun(t, e, "INSERT INTO files(n) VALUES (3)")
	mustRun(t, e, "CREATE TABLE wide(a INTEGER,b INTEGER,c INTEGER,d INTEGER,e INTEGER,f INTEGER,g INTEGER,data BLOB)")
	mustRun(t, e, "INSERT INTO wide(a) VALUES(1)")
	wide := mustRun(t, e, "SELECT * FROM wide")
	require.Len(t, pageValues(t, wide), 9)
	const q = "SELECT data FROM files WHERE n>=1 ORDER BY n"
	pageValues(t, mustRun(t, e, q))
	result := mustRun(t, e, q)
	require.NotNil(t, result.Next)
	defer result.Release()
	dest := make([]driver.Value, 1)
	for _, want := range []any{[]byte("ab"), []byte("cd"), nil, []byte{}, []byte("efg"), []byte{}, []byte("hi")} {
		require.NoError(t, result.Next(dest))
		require.Equal(t, want, dest[0])
	}
	require.ErrorIs(t, result.Next(dest), io.EOF)
}

func TestBlobGrowth(t *testing.T) {
	s := rowStream{fields: make([]record.Expression, 2)}
	left := s.boxBlob(0, codec.Blob{Bytes: []byte("ab")})
	right := s.boxBlob(1, codec.Blob{Bytes: []byte("cd")})
	require.Equal(t, []byte("ab"), left)
	// A direct scan can grow the same column before the next driver read.
	s.copyBlob(0, make([]byte, 4096))
	got, ok := s.boxBlob(0, codec.Blob{Bytes: []byte("ef")}).([]byte)
	require.True(t, ok)
	require.Equal(t, []byte("ef"), got)
	require.Equal(t, len(got), cap(got))
	require.Equal(t, []byte("cd"), right)
	require.Equal(t, []byte{}, s.boxBlob(0, codec.Blob{}))
}

func TestStreamScratch(t *testing.T) {
	var e execution
	b := binder{execution: &e}
	plan := &selection{projection: projection{limit: 1}}
	s := b.streamFor(plan)
	s.blobs = []blobBuffer{{data: []byte("small")}, {data: make([]byte, 65537)}}
	s.request.TextValue = "previous"
	s.rows(t.Context())
	e.reset()
	require.Nil(t, s.ctx)
	require.Empty(t, s.request.TextValue)
	require.Equal(t, []byte("small"), s.blobs[0].data)
	require.Nil(t, s.blobs[1].data)
	require.NotNil(t, s.read)
	s.scan.wide = make(map[string]int)
	s.borrowed = []byte("borrowed")
	e.reset()
	require.Nil(t, s.borrowed)
	s.projected = make([]any, 129)
	s.blobs = make([]blobBuffer, 65)
	e.reset()
	require.Nil(t, s.blobs)
	require.Nil(t, s.projected)
	require.Zero(t, testing.AllocsPerRun(50, func() {
		b.streamFor(plan).rows(t.Context())
		e.reset()
	}))
}

func TestDirectScan(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE samples(n INTEGER, data BLOB)")
	mustRun(t, e, "INSERT INTO samples(n,data) VALUES (1,x'61'),(3,x'62')")
	mustRun(t, e, "INSERT INTO samples(n) VALUES(2)")
	open := func(field string) driver.RowsColumnScanner {
		t.Helper()
		q := "SELECT " + field + " FROM samples WHERE n>=1 ORDER BY n"
		pageValues(t, mustRun(t, e, q))
		out := mustRun(t, e, q)
		t.Cleanup(out.Release)
		return directScanner(t, out)
	}
	var ctx driver.ScanContext
	keys := open("n")
	for i := int64(1); i <= 3; i++ {
		require.NoError(t, keys.NextRow())
		var n int64
		require.NoError(t, keys.ScanColumn(ctx, 0, &n))
		require.Equal(t, i, n)
		var s string
		require.NoError(t, keys.ScanColumn(ctx, 0, &s))
		require.Equal(t, fmt.Sprint(i), s)
	}
	require.ErrorIs(t, keys.NextRow(), io.EOF)

	blobs := open("data")
	var owned []byte
	for i, want := range [][]byte{{'a'}, nil, {'b'}} {
		require.NoError(t, blobs.NextRow())
		var data []byte
		require.NoError(t, blobs.ScanColumn(ctx, 0, &data))
		require.Equal(t, want, data)
		if i == 0 {
			owned = data
			owned[0] = 'x'
			var s string
			require.NoError(t, blobs.ScanColumn(ctx, 0, &s))
			require.Equal(t, "a", s)
		}
	}
	require.ErrorIs(t, blobs.NextRow(), io.EOF)
	require.Equal(t, []byte("x"), owned)
}

func TestEditedPage(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE edits(n INTEGER, tag TEXT)")
	mustRun(t, e, "INSERT INTO edits(n,tag) VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d')")
	const page = "SELECT n,tag FROM edits ORDER BY n LIMIT 3 OFFSET 1"
	for range 2 {
		pageValues(t, mustRun(t, e, page))
	}
	mustRun(t, e, "UPDATE edits SET n=5 WHERE n=2")
	mustRun(t, e, "DELETE FROM edits WHERE n=3")
	mustRun(t, e, "INSERT INTO edits(tag) VALUES ('missing')")
	open := mustRun(t, e, page)
	openStream, ok := open.Cursor.(*rowStream)
	require.True(t, ok)
	require.NotNil(t, openStream.order.NextDirect)
	require.Same(t, openStream.reader, openStream.order.Reader)
	mustRun(t, e, "UPDATE edits SET n=6 WHERE n=1")
	require.Equal(t, []any{int64(1), "a", int64(4), "d", int64(5), "b"}, pageValues(t, open))
	require.Equal(t, []any{int64(4), "d", int64(5), "b", int64(6), "a"}, pageValues(t, mustRun(t, e, page)))
	covered := mustRun(t, e, "SELECT n FROM edits ORDER BY n DESC,_id DESC LIMIT 4 OFFSET 1")
	coveredStream, ok := covered.Cursor.(*rowStream)
	require.True(t, ok)
	require.NotNil(t, coveredStream.order.NextDirect)
	require.Nil(t, coveredStream.order.Reader)
	require.Equal(t, []any{int64(5), int64(4), nil}, pageValues(t, covered))
}

func TestMixedScan(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE trials(n INTEGER,arm INTEGER,x REAL,data BLOB)")
	mustRun(t, e, "INSERT INTO trials(n,arm,x,data) VALUES (1,0,1.5,x'61'),(2,1,2.5,x'62')")
	pageValues(t, mustRun(t, e, "SELECT n FROM trials WHERE n>=1 ORDER BY n"))
	stmt := mustPrepare(t, "SELECT n,arm,x,data,data,_id FROM trials WHERE n>=? ORDER BY n")
	for _, start := range []int64{1, 2, 1} {
		out, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: start}}, true)
		require.NoError(t, err)
		scanner := directScanner(t, out)
		var ctx driver.ScanContext
		var id string
		var key, arm int64
		var x float64
		var a, b sql.RawBytes
		for i := start; i <= 2; i++ {
			require.NoError(t, scanner.NextRow())
			for j, dest := range []any{&key, &arm, &x, &a, &b, &id} {
				require.NoError(t, scanner.ScanColumn(ctx, j, dest))
			}
			require.Equal(t, i, key)
			require.Equal(t, i-1, arm)
			require.Equal(t, float64(i)+0.5, x)
			require.NotEmpty(t, id)
			var boxed any
			require.NoError(t, scanner.ScanColumn(ctx, 5, &boxed))
			require.Equal(t, id, boxed)
			require.NoError(t, scanner.ScanColumn(ctx, 0, &boxed))
			require.Equal(t, i, boxed)
			require.Equal(t, sql.RawBytes{byte(96 + i)}, a)
			a[0] = 0
			require.Equal(t, sql.RawBytes{byte(96 + i)}, b)
		}
		require.ErrorIs(t, scanner.NextRow(), io.EOF)
		out.Release()
	}
}

func TestTrialScan(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE runs(pos INTEGER, data BLOB, arm INTEGER, name TEXT)")
	mustRun(t, e, "INSERT INTO runs(pos,data,arm,name) VALUES (1,x'61',2,'a'),(2,x'',3,'b')")
	mustRun(t, e, "INSERT INTO runs(pos,arm,name) VALUES(3,4,'c')")
	const query = "SELECT pos,data,arm,name FROM runs WHERE pos>=1 ORDER BY pos"
	pageValues(t, mustRun(t, e, query))
	for range 2 {
		out := mustRun(t, e, query)
		scanner := directScanner(t, out)
		var ctx driver.ScanContext
		var raw sql.RawBytes
		for i, want := range []sql.RawBytes{{'a'}, {}, nil} {
			require.NoError(t, scanner.NextRow())
			var pos int64
			var arm, name string
			for j, dest := range []any{&pos, &raw, &arm, &name} {
				require.NoError(t, scanner.ScanColumn(ctx, j, dest))
			}
			require.Equal(t, int64(i+1), pos)
			require.Equal(t, fmt.Sprint(i+2), arm)
			require.Equal(t, string(rune('a'+i)), name)
			require.Equal(t, want, raw)
			if len(raw) > 0 {
				raw[0] = 'x'
			}
		}
		require.ErrorIs(t, scanner.NextRow(), io.EOF)
		out.Release()
	}
}

func TestIntegerScan(t *testing.T) {
	for _, dest := range []any{new(int), new(int8), new(int16), new(int32), new(int64), new(uint), new(uint8), new(uint16), new(uint32), new(uint64)} {
		require.False(t, scanIntegerValue(reflect.Zero(reflect.TypeOf(dest)).Interface(), 0))
		for _, n := range []int64{math.MinInt64, math.MinInt32, -129, -128, -1, 0, 127, 128, 255, 256, math.MaxUint16, math.MaxInt32, math.MaxUint32, math.MaxUint32 + 1, math.MaxInt64} {
			want := reflect.New(reflect.TypeOf(dest).Elem()).Interface()
			err := sql.ConvertAssign(driver.ScanContext{}, want, n)
			require.Equal(t, err == nil, scanIntegerValue(dest, n), "%T %d", dest, n)
			if err == nil {
				require.Equal(t, want, dest)
			}
		}
	}

	require.False(t, scanIntegerValue(new(string), 0))
}

func TestMultiBlob(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE files(n INTEGER,a BLOB,b BLOB)")
	mustRun(t, e, "INSERT INTO files(n,a,b) VALUES(1,x'01',x'0203')")
	mustRun(t, e, "INSERT INTO files(n,a) VALUES(2,x'')")
	mustRun(t, e, "INSERT INTO files(n,b) VALUES(3,x'')")
	const q = "SELECT a,b,a FROM files WHERE n>=1 ORDER BY n"
	pageValues(t, mustRun(t, e, q))
	for range 2 {
		out := mustRun(t, e, q)
		scanner := directScanner(t, out)
		var a, b, c sql.RawBytes
		for i, want := range []sql.RawBytes{{1}, {}, nil} {
			require.NoError(t, scanner.NextRow())
			for j, d := range []*sql.RawBytes{&a, &b, &c} {
				require.NoError(t, scanner.ScanColumn(driver.ScanContext{}, j, d))
			}
			require.Equal(t, want, a)
			require.Equal(t, len(a), cap(a))
			if i == 0 {
				a[0] = 9
			}
			require.Equal(t, want, c)
			require.Equal(t, []sql.RawBytes{{2, 3}, nil, {}}[i], b)
		}
		out.Release()
	}
}

func TestCursorDocuments(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE docs (n INTEGER, body JSON)")
	mustRun(t, e, `INSERT INTO docs(n,body) VALUES (1,'{"v":11}'),(2,'{"v":22}'),(3,'{"v":33}')`)
	const query = "SELECT n,json_extract(body,'$.v') FROM docs"
	check := func(rows Result) {
		values := pageValues(t, rows)
		require.Len(t, values, 6)
		require.ElementsMatch(t, [][]any{{int64(1), int64(11)}, {int64(2), int64(22)}, {int64(3), int64(33)}}, [][]any{values[:2], values[2:4], values[4:]})
	}
	check(mustRun(t, e, query))
	ordered := mustPrepare(t, query+" ORDER BY n")
	for range 2 {
		rows, err := ordered.Run(t.Context(), e, nil, true)
		require.NoError(t, err)
		check(rows)
	}
	page := mustRun(t, e, query+" WHERE n>=2 LIMIT 1 OFFSET 1")
	require.NotNil(t, page.Next)
	values := pageValues(t, page)
	require.Contains(t, [][]any{{int64(2), int64(22)}, {int64(3), int64(33)}}, values)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rows, err := ordered.Run(ctx, e, nil, true)
	require.NoError(t, err)
	require.NotNil(t, rows.Next)
	defer rows.Release()
	dest := make([]driver.Value, 2)
	require.NoError(t, rows.Next(dest))
	cancel()
	require.ErrorIs(t, rows.Next(dest), context.Canceled)
}

func TestTextScan(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE tags(tag TEXT, n INTEGER)")
	mustRun(t, e, "INSERT INTO tags(tag,n) VALUES ('b',1),('',2),('a',3)")
	mustRun(t, e, "INSERT INTO tags(n) VALUES (4)")
	const query = "SELECT tag,_id FROM tags ORDER BY tag DESC"
	pageValues(t, mustRun(t, e, query))
	out := mustRun(t, e, query)
	scanner := directScanner(t, out)
	defer out.Release()
	var ctx driver.ScanContext
	var kept []any
	for _, want := range []any{"b", "a", "", nil} {
		require.NoError(t, scanner.NextRow())
		var text, id string
		require.NoError(t, scanner.ScanColumn(ctx, 1, &id))
		require.NotEmpty(t, id)
		err := scanner.ScanColumn(ctx, 0, &text)
		if want == nil {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.Equal(t, want, text)
		}
		var key, boxedID any
		require.NoError(t, scanner.ScanColumn(ctx, 0, &key))
		require.NoError(t, scanner.ScanColumn(ctx, 1, &boxedID))
		require.Equal(t, id, boxedID)
		kept = append(kept, key)
	}
	require.ErrorIs(t, scanner.NextRow(), io.EOF)
	require.Equal(t, []any{"b", "a", "", nil}, kept)
}
