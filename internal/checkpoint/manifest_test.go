package checkpoint

import (
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChangedShards(t *testing.T) {
	a := Shard{End: 9, ID: "a"}
	b := Shard{End: 19, ID: "b"}
	c := Shard{End: ^uint64(0), ID: "c"}
	old := []Shard{a, b, c}
	assert.Empty(t, Changed(old, old))
	assert.Equal(t, []int{0, 1, 2}, Changed(nil, old))
	assert.Equal(t, []int{0, 1}, Changed(old, []Shard{{End: 4, ID: "left"}, {End: 9, ID: "right"}, b, c}))
	assert.Equal(t, []int{0}, Changed(old, []Shard{{End: 19, ID: "merged"}, c}))
	assert.Equal(t, []int{0, 1}, Changed(old, []Shard{{End: 8, ID: "a"}, b, c}))
}

func TestSplit(t *testing.T) {
	records := map[string]codec.Record{"a": {}}
	_, left := Split(records)
	assert.Nil(t, left)
	records["b"] = codec.Record{}
	mid, left := Split(records)
	require.Len(t, left, 1)
	require.Len(t, records, 1)
	shards := []Shard{{End: mid}, {End: ^uint64(0)}}
	for id := range left {
		assert.Equal(t, 0, Index(shards, id))
	}
	for id := range records {
		assert.Equal(t, 1, Index(shards, id))
	}
}

func TestManifest(t *testing.T) {
	const end = ^uint64(0)
	shards := []Shard{{End: 10, ID: "a"}, {End: end, ID: "b"}}
	for name, value := range map[string]any{
		"legacy": struct {
			Meta   codec.Checkpoint
			Shards []Shard
		}{Shards: shards},
		"current": Manifest{Shards: shards, ParentID: "old"},
	} {
		t.Run(name, func(t *testing.T) {
			data, err := codec.Pack(ManifestTag, value)
			require.NoError(t, err)
			m, err := Decode(data)
			require.NoError(t, err)
			assert.True(t, m.Valid())
			assert.Equal(t, shards, m.Shards)
			if name == "legacy" {
				assert.Empty(t, m.ParentID)
			} else {
				assert.Equal(t, "old", m.ParentID)
			}
			_, err = Decode(data[:len(data)-1])
			assert.Error(t, err)
		})
	}
	for _, bad := range [][]Shard{nil, shards[:1], {{End: end, ID: "../x"}}, {{ID: "a"}, {End: end, ID: "a"}}, {{End: end, ID: "x"}, {End: end, ID: "y"}}} {
		assert.False(t, Manifest{Shards: bad}.Valid())
	}
}

func TestPublication(t *testing.T) {
	head := Pointer{ID: "head", Parts: 2}
	assert.Equal(t, "head.1.bin", head.Part(1))
	names := []string{"seg.bin"}
	m := Manifest{Meta: codec.Checkpoint{Coverage: names}, Shards: []Shard{{ID: "a"}}}
	assert.True(t, head.Unchanged(m, names, 3))
	assert.True(t, head.Unchanged(m, nil, 3))
	assert.False(t, head.Unchanged(m, names, 4), "orphaned objects require a fresh publication")
	assert.False(t, head.Unchanged(m, []string{"later.bin"}, 3))
}

func TestFrame(t *testing.T) {
	raw := []byte("{\"v\":42}")
	records := map[string]codec.Record{"a": {Payload: raw}, "b": {Payload: codec.Compress(raw)}}
	Frame(records)
	assert.Equal(t, records["b"].Payload, records["a"].Payload)
	decoded, err := codec.Decompress(records["a"].Payload, 1024)
	require.NoError(t, err)
	assert.Equal(t, raw, decoded)
	c := codec.Checkpoint{Records: records}
	size, err := Size(c)
	require.NoError(t, err)
	exact, err := codec.Size(c)
	require.NoError(t, err)
	assert.Equal(t, exact, size)
	records["big"] = codec.Record{Payload: make([]byte, Target+1)}
	size, err = Size(c)
	require.NoError(t, err)
	assert.Greater(t, size, int64(Target))
}

func TestColumnSize(t *testing.T) {
	c := codec.Checkpoint{Records: make(map[string]codec.Record)}
	for _, n := range []int{0, 1, 127, 128, 16383, 16384, 65536} {
		c.Records["row"] = codec.Record{Payload: make([]byte, n)}
		want, err := Size(c)
		require.NoError(t, err)
		c.Records["row"] = codec.Record{Base: &column.Ref{FrameSize: uint32(n)}}
		got, err := Size(c)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}
