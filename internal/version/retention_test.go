package version

import (
	"testing"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetention(t *testing.T) {
	head := checkpoint.Pointer{ID: "manifest", Parts: 3}
	plan := Retention[uint64]{Names: []string{"a", "b", "c"}}
	plan.Begin(checkpoint.Pointer{})
	assert.Equal(t, plan.Names, plan.Prunable())
	assert.Zero(t, plan.Extra(head, nil))
	plan.Begin(checkpoint.Pointer{ID: testIndexID, Parts: 2})
	gen := Generation{Head: head, Segments: []string{"b"}}
	heads := plan.Mark(nil, gen, []string{"a"})
	heads = plan.Mark(heads, gen, nil)
	heads = plan.Mark(heads, Generation{Head: checkpoint.Pointer{ID: "inline"}}, nil)
	require.Equal(t, []checkpoint.Pointer{head}, heads)
	assert.Equal(t, []string{"c"}, plan.Prunable())
	assert.Equal(t, 6, plan.Extra(checkpoint.Pointer{}, nil))
	plan.Live["shard"] = 1
	assert.Equal(t, 3, plan.Extra(head, []checkpoint.Shard{{ID: "shard"}}))
}
