package codec

import (
	"fmt"
	"maps"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFields(t *testing.T) {
	for _, n := range []int{0, 1, smallLimit, smallLimit + 1, 64} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			fields := NewFields(n)
			expected := map[string]Stamp{}
			for i := range 2*smallLimit + 1 {
				name := fmt.Sprint(i)
				_, ok := fields.Get(name)
				require.False(t, ok)
				for j := range 2 {
					s := Stamp{Physical: int64(i), Logical: uint32(j), Actor: name}
					require.True(t, fields.Accepts(name, s))
					fields.Advance(name, s)
					require.False(t, fields.Accepts(name, s))
					fields.Advance(name, Stamp{})
					expected[name] = s
					require.Equal(t, len(expected), fields.Len())
					require.Equal(t, expected, maps.Collect(fields.All))
					got, found := fields.Get(name)
					require.True(t, found)
					require.Equal(t, s, got)
				}
				for range fields.All {
					break
				}
			}
		})
	}
}

func TestSharedClocks(t *testing.T) {
	for _, n := range []int{1, 2, 8, 9, 64} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			var layouts Layouts
			build := func(s Stamp, reverse bool) Fields {
				f := layouts.Start(s, n)
				for i := range n {
					if reverse {
						i = n - i - 1
					}
					f.Advance(strconv.Itoa(i), s)
				}
				layouts.Share(&f)
				return f
			}
			first := Stamp{Physical: 1, Actor: "alpha"}
			second := Stamp{Physical: 1, Actor: "beta"}
			third := Stamp{Physical: 1, Logical: 1, Actor: "alpha"}
			a, b := build(first, false), build(second, true)
			require.Same(t, a.set, b.set)
			c := build(third, false)
			require.Same(t, a.set, c.set)
			b.Advance("0", first)
			require.Same(t, a.set, b.set)
			b.Advance("0", third)
			require.NotSame(t, a.set, b.set)
			c.SetExistence(first)
			require.NotSame(t, a.set, c.set)
			expected := func(s Stamp) map[string]Stamp {
				m := make(map[string]Stamp, n)
				for i := range n {
					m[strconv.Itoa(i)] = s
				}
				return m
			}
			changed := expected(second)
			changed["0"] = third
			require.Equal(t, expected(first), maps.Collect(a.All))
			require.Equal(t, changed, maps.Collect(b.All))
			require.Equal(t, expected(third), maps.Collect(c.All))
		})
	}
}

func TestLayoutCollision(t *testing.T) {
	var layouts Layouts
	s := Stamp{Physical: 1}
	// More single-field layouts than slots guarantees a collision.
	for i := range len(layouts.slots) + 1 {
		key := strconv.Itoa(i)
		f := layouts.Start(s, 1)
		f.Advance(key, s)
		layouts.Share(&f)
		require.Equal(t, map[string]Stamp{key: s}, maps.Collect(f.All))
	}
	f := layouts.Start(s, 2)
	f.Advance("a", s)
	f.Advance("b", Stamp{Physical: 2})
	layouts.Share(&f)
	require.False(t, f.set.shared)
}

func BenchmarkFieldClocks(b *testing.B) {
	for _, n := range []int{1, 2, 8, 16, 64} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			var layouts Layouts
			names := make([]string, n)
			for i := range names {
				names[i] = strconv.Itoa(i)
			}
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				s := Stamp{Physical: int64(i + 1), Actor: "layout-bench"}
				f := layouts.Start(s, n)
				for _, name := range names {
					f.Advance(name, s)
				}
				layouts.Share(&f)
				if f.Len() != n {
					b.Fatal(f.Len())
				}
			}
		})
	}
}

func TestSparseClocks(t *testing.T) {
	var layouts Layouts
	clock := Stamp{Physical: 5, Actor: "a"}
	old := Stamp{Physical: 2, Actor: "b"}
	build := func(first Stamp) Fields {
		f := layouts.Start(clock, 64)
		f.Advance("0", first)
		for i := 1; i < 64; i++ {
			f.Advance(strconv.Itoa(i), clock)
		}
		layouts.Share(&f)
		return f
	}
	shared := build(clock)
	edited := build(old)
	require.Same(t, shared.set, edited.set.base)
	require.Len(t, edited.set.small, 1)
	expected := maps.Collect(shared.All)
	expected["0"] = old
	require.Equal(t, expected, maps.Collect(edited.All))
	middle := Stamp{Physical: 3, Actor: "b"}
	edited.Advance("0", middle)
	edited.Advance("1", middle)
	expected["0"] = middle
	require.Equal(t, expected, maps.Collect(edited.All))
	require.Equal(t, 64, edited.Len())
	_, ok := edited.Get("missing")
	require.False(t, ok)
	edited.Advance("new", old)
	expected["new"] = old
	require.Equal(t, expected, maps.Collect(edited.All))
	require.Equal(t, 64, shared.Len())
	fresh := build(clock)
	fresh.Advance("0", Stamp{Physical: 6})
	fresh.SetExistence(Stamp{Physical: 7})
	got := maps.Collect(fresh.All)
	require.Equal(t, int64(6), got["0"].Physical)
	require.Equal(t, clock, got["1"])
}

func TestFieldColumn(t *testing.T) {
	var layouts Layouts
	build := func(n int64) Fields {
		s := Stamp{Physical: n, Actor: "a"}
		f := layouts.Start(s, 2)
		f.Advance("foo", s)
		f.Advance("bar", s)
		layouts.Share(&f)
		return f
	}
	var want [32]Fields
	c := NewFieldColumn(len(want))
	set := func(slot uint32, f Fields) {
		t.Helper()
		want[slot] = f
		c.Set(slot, f)
		for i, expected := range want {
			require.Equal(t, expected, c.At(uint32(i)))
		}
	}
	for i := range want {
		set(uint32(i), build(int64(i+1)))
	}
	require.Nil(t, c.private)
	require.Nil(t, c.dense)
	edit := c.At(3)
	edit.Advance("foo", Stamp{Physical: 33, Actor: "b"})
	set(3, edit)
	set(4, Fields{})
	set(3, build(4))
	require.Empty(t, c.private)
	edit.SetExistence(Stamp{Physical: 34, Actor: "a"})
	set(5, edit)
	for i := range uint32(4) {
		f := build(10)
		f.Existence.Logical = i + 1
		set(i, f)
	}
	require.NotNil(t, c.dense)
	require.Nil(t, c.private)
	require.Nil(t, c.times)
	set(2, Fields{})
}
