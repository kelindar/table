package waltest

import (
	"math/bits"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPlan(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	ids := []string{"offline", "both", "other"}
	model := map[string]int64{"offline": 0, "both": 1 << 48, "other": 2 << 48}
	for round := range 6 {
		plan := Plan(rng, round, ids, model)
		if round < 2 {
			assert.Equal(t, round == 0, plan.Compact)
		}
		seen := make(map[string]int64)
		for _, edits := range [][]Edit{plan.Blocked, plan.Uploaded} {
			for _, edit := range edits {
				assert.Equal(t, 1, bits.OnesCount64(uint64(edit.Delta)))
				assert.Zero(t, edit.Delta&^(int64(255)<<(8*round)))
				assert.Zero(t, seen[edit.ID]&edit.Delta)
				seen[edit.ID] |= edit.Delta
			}
		}
		before := model["offline"]
		remote := plan.Advance()
		assert.Equal(t, before, remote["offline"])
		assert.Greater(t, model["offline"], before)
		assert.Equal(t, model["both"], remote["both"])
	}
}

func TestAdvance(t *testing.T) {
	model := map[string]int64{"a": 4, "b": 8}
	plan := Round{Before: model, Blocked: []Edit{{"a", 1}, {"b", 2}}, Uploaded: []Edit{{"b", 1}}}
	remote := plan.Advance()
	assert.Equal(t, map[string]int64{"a": 5, "b": 11}, model)
	assert.Equal(t, map[string]int64{"a": 4, "b": 11}, remote)
}
