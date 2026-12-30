package column

import (
	"testing"

	"github.com/kelindar/bitmap"
	"github.com/stretchr/testify/require"
)

func TestSparse(t *testing.T) {
	for _, width := range []int{0, 2} {
		var c Values
		for _, i := range []uint32{0, 2, 63, 64, 131, 500} {
			c.Append(i, width, []byte{byte(i), 7})
		}
		require.True(t, c.Seal(501, width))
		for i := range uint32(501) {
			data, ok := c.At(i)
			require.Equal(t, c.Valid.Contains(i), ok)
			if ok {
				require.Equal(t, []byte{byte(i), 7}, data)
				require.Equal(t, 2, cap(data))
			}
		}
	}
	b := new(Block)
	b.Row.Append(1, 0, nil)
	require.True(t, b.SealRows(3))
	require.Equal(t, 3, b.Len())
	_, ok := b.Row.At(1)
	require.True(t, ok)
	_, ok = b.Fields["absent"].At(1)
	require.False(t, ok)
}

func TestBounds(t *testing.T) {
	for _, c := range []Values{
		{Valid: bitmap.Bitmap{3}},
		{Valid: bitmap.Bitmap{0, 0}},
		{Valid: bitmap.Bitmap{4}},
		{Valid: bitmap.Bitmap{1}, Ends: []uint32{2}},
		{Valid: bitmap.Bitmap{3}, Ends: []uint32{2, 1}, Data: []byte{1}},
	} {
		require.False(t, c.Seal(2, 0))
	}
}

func TestCopy(t *testing.T) {
	src := Block{Fields: map[string]*Values{"a": {}, "b": {}}}
	src.Row.Append(1, 0, []byte("{}"))
	src.Fields["a"].Append(1, 1, []byte{7})
	src.Fields["a"].Append(2, 1, []byte{9})
	require.True(t, src.SealRows(3))
	for _, c := range src.Fields {
		require.True(t, c.Seal(3, 1))
	}
	dst := Block{Fields: make(map[string]*Values)}
	require.Equal(t, 1, dst.Copy(0, &Ref{Block: &src, Slot: 2}))
	require.Equal(t, 3, dst.Copy(1, &Ref{Block: &src, Slot: 1}))
	clear(src.Fields["a"].Data)
	require.Equal(t, []byte{9, 7}, dst.Fields["a"].Data)
	require.NotContains(t, dst.Fields, "b")
	require.Equal(t, []byte("{}"), dst.Row.Data)
}

func TestBooleanCopy(t *testing.T) {
	var src, dst Block
	const key = "active"
	src.IndexBool(key, 0, 0)
	src.IndexBool(key, 129, 1)
	src.IndexBool("private", 129, 0)
	for i, slot := range []uint32{129, 64, 0} {
		dst.Copy(uint32(i), &Ref{Block: &src, Slot: slot})
	}
	require.Equal(t, bitmap.Bitmap{4}, dst.Bools["active"][0])
	require.Equal(t, bitmap.Bitmap{1}, dst.Bools["active"][1])
	require.Equal(t, bitmap.Bitmap{1}, dst.Bools["private"][0])
	require.Empty(t, dst.Bools["private"][1])
}

func TestSlotReference(t *testing.T) {
	for name, b := range map[string]*Block{
		"dense":  {IDs: "abcxyz", IDWidth: 3},
		"packed": {Refs: []Ref{{ID: "abc"}, {ID: "xyz", Slot: 1}}},
	} {
		t.Run(name, func(t *testing.T) {
			if b.Refs != nil {
				b.Refs[1].Block = b
			}
			require.Equal(t, Ref{Block: b, ID: "xyz", Slot: 1}, b.RefAt(1))
		})
	}
}

func TestIndexName(t *testing.T) {
	q := Seek{Order: Order{Field: "n"}}
	require.Equal(t, "n", q.IndexName())
	q.Prefix = "team"
	require.Equal(t, "team, n", q.IndexName())
}

func TestNullableInts(t *testing.T) {
	var c Ints
	for i := range 130 {
		c.Append(i, 130, int64(i), i != 63 && i != 64 && i != 129)
	}
	require.Len(t, c.Small, 127)
	require.Equal(t, 127, c.Len())
	for range 2 {
		scan := c
		for i := range 130 {
			v, ok := scan.Next(i)
			require.Equal(t, i != 63 && i != 64 && i != 129, ok)
			if ok {
				require.Equal(t, int64(i), v)
			}
		}
		require.Equal(t, 3, scan.skipped)
	}
}

func TestCachedText(t *testing.T) {
	q := Seek{AggregateText: "tag"}
	require.Nil(t, q.CachedText())
	c := &Values{}
	q.Cache = &ScanCache{Text: map[string]*Values{"tag": c}}
	require.Nil(t, q.CachedText())
	c.Ends = []uint32{}
	q.Cache.Mu.Lock()
	require.Nil(t, q.CachedText())
	q.Cache.Mu.Unlock()
	require.Same(t, c, q.CachedText())
}

func TestIntegerWidth(t *testing.T) {
	for _, wide := range []int64{1 << 31, -1<<31 - 1, 1<<63 - 1, -1 << 63} {
		var c Ints
		c.Append(0, 5, -1<<31, true)
		c.Append(1, 5, 0, false)
		c.Append(2, 5, 1<<31-1, true)
		require.Equal(t, []int32{-1 << 31, 1<<31 - 1}, c.Small)
		require.Nil(t, c.Values)
		require.Equal(t, int64(-1), c.Sum)
		c.Append(3, 5, wide, true)
		c.Append(4, 5, 7, true)
		require.Nil(t, c.Small)
		require.Equal(t, []int64{-1 << 31, 1<<31 - 1, wide, 7}, c.Values)
		for i, want := range []int64{-1 << 31, 0, 1<<31 - 1, wide, 7} {
			got, ok := c.Next(i)
			require.Equal(t, i != 1, ok)
			require.Equal(t, want, got)
		}
	}
}
