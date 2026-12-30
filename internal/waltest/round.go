// Package waltest models the expected state after a WAL writer crashes.
// It is independent of the table and storage implementations.
package waltest

import (
	"maps"
	"math/rand"
)

// Edit adds a unique bit to one score. The sum is independent of writer
// scheduling, and lost updates cannot hide behind a later Set.
type Edit struct {
	ID    string
	Delta int64
}

// Round describes a writer process and its initial state.
type Round struct {
	Before            map[string]int64
	Blocked, Uploaded []Edit
	Compact           bool
}

// Plan chooses disjoint score bits for round 0 through 5. It borrows model
// for the initial scores and preserves the supplied row order when sampling.
func Plan(rng *rand.Rand, round int, ids []string, model map[string]int64) Round {
	// Exercise both checkpoint paths before randomizing the remaining rounds.
	plan := Round{Before: model, Compact: round == 0 || (round > 1 && rng.Intn(2) == 0)}
	for i, id := range ids {
		// Always leave at least one WAL-only row and one overlapping row.
		count := 2 + rng.Intn(7)
		split := rng.Intn(count + 1)
		switch i {
		case 0:
			split = count
		case 1:
			split = 1
		}
		for j, bit := range rng.Perm(8)[:count] {
			add := Edit{id, 1 << (round*8 + bit)}
			if j < split {
				plan.Blocked = append(plan.Blocked, add)
			} else {
				plan.Uploaded = append(plan.Uploaded, add)
			}
		}
	}

	return plan
}

// Advance applies the edits to Before in place and returns an independent
// snapshot of the scores visible without local WAL recovery.
func (plan Round) Advance() map[string]int64 {
	// A later uploaded score includes all earlier edits to that row.
	model := plan.Before
	remote := maps.Clone(model)
	for _, a := range plan.Blocked {
		model[a.ID] += a.Delta
	}
	for _, a := range plan.Uploaded {
		model[a.ID] += a.Delta
		remote[a.ID] = model[a.ID]
	}
	return remote
}
