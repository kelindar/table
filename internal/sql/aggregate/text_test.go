package aggregate

import (
	"context"
	"strings"
	"testing"

	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/require"
)

const distinctTags = "count(distinct tag)"

func TestTextGroups(t *testing.T) {
	var col column.Text
	var nums column.Ints
	for i := range 512 {
		nums.Append(i, 512, int64(i%2), i%4 != 3)
		if i%4 != 3 {
			col.Append(uint32(i), 0, []byte([]string{"", "b", "a"}[i%4]))
		}
	}
	require.True(t, col.Seal(512, 0))
	cache := &column.ScanCache{Rows: 512, Text: map[string]*column.Text{"tag": &col}, Fields: map[string]column.Ints{"n": nums}}
	b := numbers{named: true}
	nonempty := ColumnTest{Name: "tag", Node: &ast.BinaryExpr{Op: ast.NE}}
	for _, tc := range []struct {
		query  string
		filter ColumnTest
		want   []any
	}{
		{distinctTags, ColumnTest{}, []any{int64(3)}},
		{"min(tag),max(tag),count(*)", ColumnTest{}, []any{"", "b", int64(512)}},
		{"min(tag),count(tag)", ColumnTest{}, []any{"", int64(384)}},
		{"max(tag)", ColumnTest{}, []any{"b"}},
		{"tag,count(*) GROUP BY tag ORDER BY tag", ColumnTest{}, []any{nil, int64(128), "", int64(128), "a", int64(128), "b", int64(128)}},
		{"tag,count(distinct n) GROUP BY tag ORDER BY tag", nonempty, []any{"a", int64(1), "b", int64(1)}},
		{"n,tag,count(*) GROUP BY n,tag ORDER BY tag", ColumnTest{}, []any{nil, nil, int64(128), int64(0), "", int64(128), int64(0), "a", int64(128), int64(1), "b", int64(128)}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			p, err := b.plan(t, tc.query)
			require.NoError(t, err)
			if len(p.keys) > 0 {
				p.keys[len(p.keys)-1].Name = "tag"
			} else {
				p.inputs[0].Name = "tag"
				p.bindInputs()
			}
			for range 2 {
				require.NoError(t, p.Init(nil))
				done, err := p.ScanText(t.Context(), &column.Seek{Cache: cache, AggregateText: "tag"}, nil, nil, tc.filter)
				require.NoError(t, err)
				require.True(t, done)
				out, err := p.Finish(t.Context(), record.Result{}, 0, 10)
				require.NoError(t, err)
				require.Equal(t, tc.want, out.Values)
				p.Reset()
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			require.NoError(t, p.Init(nil))
			_, err = p.ScanText(ctx, &column.Seek{Cache: cache, AggregateText: "tag"}, nil, nil, tc.filter)
			require.ErrorIs(t, err, context.Canceled)
			p.Reset()
			require.NoError(t, p.Init(&limit.Meter{Options: limit.Options{MaxGroups: 1}}))
			_, err = p.ScanText(t.Context(), &column.Seek{Cache: cache, AggregateText: "tag"}, nil, nil, tc.filter)
			if p.block == nil {
				require.ErrorContains(t, err, "exceeds 1 groups")
			}
		})
	}
}

func TestTextFallback(t *testing.T) {
	b := numbers{named: true}
	col := &column.Text{}
	col.Ends = []uint32{}
	cache := &column.ScanCache{Rows: 512, Text: map[string]*column.Text{"tag": col}}
	q := &column.Seek{Cache: cache, AggregateText: "tag"}
	for _, query := range []string{"count(tag)", distinctTags, "sum(n) GROUP BY tag", "count(*) GROUP BY n,tag", "count(*) GROUP BY tag COLLATE NOCASE"} {
		p, err := b.plan(t, query)
		require.NoError(t, err)
		require.NoError(t, p.Init(nil))
		var filter ColumnTest
		if query == distinctTags {
			filter.Node = &ast.BinaryExpr{Op: ast.NE}
		}
		if len(p.keys) > 0 {
			p.keys[len(p.keys)-1].Name = "tag"
		}
		if len(p.keys) == 2 {
			require.Equal(t, "tag", p.TextInput())
		}
		for _, req := range []*column.Seek{{}, {Cache: cache}, q} {
			done, err := p.ScanText(t.Context(), req, nil, nil, filter)
			require.NoError(t, err)
			require.False(t, done, query)
		}
	}
}

func TestMixedNulls(t *testing.T) {
	var col column.Values
	var nums column.Ints
	for i := range 512 {
		nums.Append(i, 512, 0, i%2 == 0)
		if i%4 < 2 {
			col.Append(uint32(i), 0, nil)
		}
	}
	require.True(t, col.Seal(512, 0))
	b := numbers{named: true}
	p, err := b.plan(t, "n,tag,count(*) GROUP BY n,tag ORDER BY n,tag")
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, p.Init(nil))
		ints := nums
		require.NoError(t, p.groupText(t.Context(), &col, 512, &ints, ColumnTest{}))
		out, err := p.Finish(t.Context(), record.Result{}, 0, 10)
		require.NoError(t, err)
		require.Equal(t, []any{nil, nil, int64(128), nil, "", int64(128), int64(0), nil, int64(128), int64(0), "", int64(128)}, out.Values)
		p.Reset()
	}
}

func TestCachedBounds(t *testing.T) {
	for _, tag := range []string{"", "plum", strings.Repeat("x", 4097)} {
		col := new(column.Text)
		col.Ends = []uint32{}
		if tag != "" {
			col.Append(1, 0, []byte(tag))
		}
		require.True(t, col.Seal(512, 0))
		cache := &column.ScanCache{Rows: 512, Text: map[string]*column.Text{"tag": col}}
		q := &column.Seek{Cache: cache, AggregateText: "tag"}
		p, err := new(numbers).plan(t, "min(tag),max(tag),count(tag),count(*)")
		require.NoError(t, err)
		p.inputs[0].Name = "tag"
		p.bindInputs()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = p.ScanText(ctx, q, nil, nil, ColumnTest{})
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, col.Bounds.Load())
		p.Reset()
		for range 2 {
			require.NoError(t, p.Init(nil))
			done, err := p.ScanText(t.Context(), q, nil, nil, ColumnTest{})
			require.NoError(t, err)
			require.True(t, done)
			out, err := p.Finish(t.Context(), record.Result{}, 0, 1)
			require.NoError(t, err)
			if tag == "" {
				require.Equal(t, []any{nil, nil, int64(0), int64(512)}, out.Values)
			} else {
				require.Equal(t, []any{tag, tag, int64(1), int64(512)}, out.Values)
			}
			require.Equal(t, len(tag) <= 4096, col.Bounds.Load() != nil)
			p.Reset()
		}
	}
}
