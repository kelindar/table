package checkpoint

import (
	"testing"

	"github.com/kelindar/table/internal/codec"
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
