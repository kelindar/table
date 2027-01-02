package version

import (
	"slices"

	"github.com/kelindar/table/internal/checkpoint"
)

// Retention tracks one listing and one version index for checkpointing and cleanup.
type Retention[V ~uint64] struct {
	Released V
	Live     map[string]int
	held     map[string]bool
	Names    []string
}

// Prunable filters Names in place to segments free of pins.
func (plan Retention[V]) Prunable() []string {
	if len(plan.held) == 0 {
		return plan.Names
	}
	return slices.DeleteFunc(plan.Names, func(name string) bool { return plan.held[name] })
}

// Extra counts retained objects outside the current generation.
func (plan Retention[V]) Extra(head checkpoint.Pointer, shards []checkpoint.Shard) int {
	live := plan.Live
	if len(live) == 0 {
		return 0
	}
	n := -live[head.ID]
	for _, parts := range live {
		n += parts
	}
	for _, part := range shards {
		n -= live[part.ID]
	}
	return n
}

// Begin starts a fresh mark set for the published directory.
func (plan *Retention[V]) Begin(index checkpoint.Pointer) {
	plan.Live = make(map[string]int)
	plan.held = nil
	if index.ID != "" {
		plan.Live[index.ID] = int(index.Parts)
	}
}

// Mark retains the generation and queues unseen manifests for shard discovery.
func (plan *Retention[V]) Mark(heads []checkpoint.Pointer, p Generation, prefix []string) []checkpoint.Pointer {
	if plan.held == nil {
		plan.held = make(map[string]bool)
	}
	for _, name := range prefix {
		plan.held[name] = true
	}
	for _, name := range p.Segments {
		plan.held[name] = true
	}
	h := p.Head
	if h.ID == "" || plan.Live[h.ID] != 0 {
		return heads
	}
	plan.Live[h.ID] = max(1, int(h.Parts))
	if h.Parts == 0 {
		return heads
	}
	return append(heads, h)
}
