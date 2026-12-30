// Package order sorts snapshot keys and selects ranges within prefix partitions.
package order

import (
	"cmp"
	"slices"
	"sort"
	"strings"

	"github.com/kelindar/table/internal/column"
)

// Location identifies a row in a captured snapshot. Page zero is the delta.
type Location struct{ Page, Slot uint32 }

// Entry pairs a sortable key with its snapshot location.
type Entry[T cmp.Ordered] struct {
	Key T
	Location
}

// MissingPage flags a missing key without growing every entry.
const MissingPage uint32 = 1 << 31

type partition struct {
	start, end, missing int
}

// Index records the ranges of a sorted snapshot.
type Index struct {
	NullsHigh bool
	Missing   int
	dense     bool
	group     func(any) partition
}

// Groups links entries by prefix while the snapshot is scanned.
type Groups[K comparable] struct {
	parts map[K]partition
	next  []int
}

// NewGroups starts a partitioned index, even when no row has a valid prefix.
func NewGroups[K comparable]() Groups[K] {
	return Groups[K]{parts: make(map[K]partition)}
}

// Link tracks contiguous runs without an extra array until a
// prefix reappears after a gap.
func (g *Groups[K]) Link[T cmp.Ordered](prefix K, entries []Entry[T], missing bool) {
	part := g.parts[prefix]
	switch {
	case part.end == 0:
		part.start = len(entries)
	case part.end != len(entries):
		if g.next == nil {
			g.next = make([]int, len(entries), cap(entries))
		}
		g.next[part.end-1] = len(entries)
	}
	if g.next != nil {
		g.next = append(g.next, 0)
	}
	if missing {
		part.missing++
	}
	part.end = len(entries) + 1
	g.parts[prefix] = part
}

// Sort orders each partition in place unless interleaved groups require a scatter.
// The comparator breaks ties against the snapshot that owns the entries.
func (v *Index) Sort[T cmp.Ordered, K comparable](entries []Entry[T], groups Groups[K], compare func(Entry[T], Entry[T]) int) []Entry[T] {
	parts, next := groups.parts, groups.next
	if parts == nil {
		v.dense = sortEntries(entries, v.Missing, compare)
		return entries
	}
	// Already clustered prefixes, including unique keys, need no scatter.
	out := entries
	if next != nil {
		out = make([]Entry[T], 0, len(entries))
	}
	for k, p := range parts {
		if next != nil {
			start := len(out)
			for i := p.start; i < p.end; i = max(i+1, next[i]) {
				out = append(out, entries[i])
			}
			p.start, p.end = start, len(out)
			parts[k] = p
		}
		sortEntries(out[p.start:p.end], p.missing, compare)
	}
	v.group = func(key any) partition {
		k, ok := key.(K)
		if !ok {
			return partition{}
		}
		return parts[k]
	}
	return out
}

func sortEntries[T cmp.Ordered](entries []Entry[T], missing int, compare func(Entry[T], Entry[T]) int) bool {
	if len(entries) < 2 {
		return false
	}
	if numbers, ok := any(entries).([]Entry[int64]); ok && missing == 0 && orderIntegers(numbers) {
		return numbers[len(numbers)-1].Key-numbers[0].Key == int64(len(numbers)-1)
	}
	slices.SortFunc(entries, compare)
	return false
}

// Strictly increasing keys need no tie-breaking. For a dense permutation,
// swap each entry into its final slot. A duplicate or gap falls back to
// comparison sorting with every key and location still paired.
func orderIntegers(entries []Entry[int64]) bool {
	low, high := entries[0].Key, entries[0].Key
	sorted := true
	for _, e := range entries[1:] {
		if e.Key <= high {
			sorted = false
		}
		low, high = min(low, e.Key), max(high, e.Key)
	}
	if sorted {
		return true
	}
	if uint64(high)-uint64(low) != uint64(len(entries)-1) {
		return false
	}
	for i := range entries {
		for {
			j := int(entries[i].Key - low)
			if i == j {
				break
			}
			if entries[j].Key == entries[i].Key {
				return false
			}
			entries[i], entries[j] = entries[j], entries[i]
		}
	}
	return true
}

// Restrict borrows the matching slice. Only tuple ties need the snapshot ID.
func (v *Index) Restrict[T cmp.Ordered](q *column.Seek, entries []Entry[T], id func(Location) string) []Entry[T] {
	missing := v.Missing
	if v.group != nil {
		part := v.group(q.Equal)
		entries = entries[part.start:part.end]
		missing = part.missing
	}
	if q.Low.Value == nil && q.High.Value == nil {
		return entries
	}
	if v.NullsHigh {
		entries = entries[:len(entries)-missing]
	} else {
		entries = entries[missing:]
	}
	if q.Low.Value != nil {
		entries = entries[v.searchBound(entries, &q.Low, false, id):]
	}
	if q.High.Value != nil {
		entries = entries[:v.searchBound(entries, &q.High, true, id)]
	}
	return entries
}

func (v *Index) searchBound[T cmp.Ordered](entries []Entry[T], bound *column.Bound, upper bool, id func(Location) string) int {
	key, ok := bound.Value.(T)
	if !ok {
		panic("table: invalid index bound")
	}
	// Consecutive integers have one possible match. Clamp before
	// subtracting so the distance fits even at the signed limits.
	start := 0
	if n, integer := bound.Value.(int64); integer && v.dense {
		if nums, ok := any(entries).([]Entry[int64]); ok && len(nums) > 0 {
			first := nums[0].Key
			start = int(min(max(n, first), nums[len(nums)-1].Key) - first)
			entries = entries[start : start+1]
		}
	}
	return start + sort.Search(len(entries), func(i int) bool {
		switch k := entries[i].Key; {
		case k < key:
			return false
		case k > key:
			return true
		case bound.Tuple:
			if c := strings.Compare(id(entries[i].Location), bound.ID); c != 0 {
				return c > 0
			}
		}
		return bound.Inclusive != upper
	})
}
