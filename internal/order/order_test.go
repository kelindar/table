package order

import (
	"cmp"
	"slices"
	"testing"

	"github.com/kelindar/table/internal/column"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDenseOrder(t *testing.T) {
	for _, keys := range [][]int64{
		nil, {9}, {-1, 0, 1}, {-10, 0, 30}, {-2, -3, -4}, {3, 1, 3, 4}, {4, 1, 1, 2}, {1<<63 - 1, -1 << 63}, {-1<<63 + 1, -1 << 63}, {1<<63 - 1, 1<<63 - 3, 1<<63 - 2},
	} {
		var idx Index
		var entries []Entry[int64]
		for i, k := range keys {
			entries = append(entries, Entry[int64]{k, Location{Slot: uint32(i)}})
		}
		compare := func(a, b Entry[int64]) int {
			if n := cmp.Compare(a.Key, b.Key); n != 0 {
				return n
			}
			return cmp.Compare(b.Slot, a.Slot)
		}
		want := slices.Clone(entries)
		slices.SortFunc(want, compare)
		entries = idx.Sort(entries, Groups[string]{}, compare)
		require.Equal(t, want, entries)
		dense := len(entries) > 1
		for i := 1; i < len(entries); i++ {
			dense = dense && entries[i].Key == entries[i-1].Key+1
		}
		require.Equal(t, dense, idx.dense)
	}
}

func TestDenseBounds(t *testing.T) {
	// Compare both cuts with binary search, including the empty suffix
	// when a lower bound skips the entire index.
	for _, start := range []int64{-1 << 63, -2, 1<<63 - 4} {
		idx := Index{dense: true}
		var entries []Entry[int64]
		for i := range 4 {
			entries = append(entries, Entry[int64]{start + int64(i), Location{Slot: uint32(i)}})
		}
		ordinary := idx
		ordinary.dense = false
		check := func(q *column.Seek) {
			t.Helper()
			id := func(Location) string { return "b" }
			require.Equal(t, ordinary.Restrict(q, entries, id), idx.Restrict(q, entries, id))
		}
		for _, key := range []int64{-1 << 63, start, start + 2, start + 3, 1<<63 - 1} {
			for _, id := range []string{"", "a", "b", "c"} {
				for _, inclusive := range []bool{true, false} {
					bound := column.Bound{Value: key, ID: id, Tuple: id != "", Inclusive: inclusive}
					check(&column.Seek{Low: bound})
					check(&column.Seek{High: bound})
					check(&column.Seek{Low: bound, High: column.Bound{Value: start + 3}})
				}
			}
		}
	}
}

func TestPartitionRanges(t *testing.T) {
	for _, sequence := range []string{"aaabb", "ababa"} {
		t.Run(sequence, func(t *testing.T) {
			groups := NewGroups[rune]()
			var entries []Entry[int64]
			for i, k := range sequence {
				groups.Link(k, entries, i == 0)
				entries = append(entries, Entry[int64]{Key: int64(i)})
			}
			idx := Index{}
			sorted := idx.Sort(entries, groups, func(a, b Entry[int64]) int { return cmp.Compare(a.Key, b.Key) })
			assert.Equal(t, sequence == "aaabb", &entries[0] == &sorted[0])
			q := &column.Seek{Equal: 'a'}
			assert.Len(t, idx.Restrict(q, sorted, nil), 3)
			q.Low = column.Bound{Value: int64(-1)}
			matches := idx.Restrict(q, sorted, nil)
			require.Len(t, matches, 2)
			assert.Positive(t, matches[0].Key)
			q.Equal = "a"
			assert.Empty(t, idx.Restrict(q, sorted, nil))
		})
	}
}

func TestMissingBounds(t *testing.T) {
	idx := Index{NullsHigh: true, Missing: 1}
	entries := []Entry[string]{{Key: "a"}, {Key: "b"}, {Location: Location{Page: MissingPage}}}
	q := &column.Seek{High: column.Bound{Value: "c"}}
	assert.Equal(t, entries[:2], idx.Restrict(q, entries, nil))
	q.High.Value = int64(1)
	assert.PanicsWithValue(t, "table: invalid index bound", func() { idx.Restrict(q, entries, nil) })
}
