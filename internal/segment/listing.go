package segment

import (
	"context"
	"io/fs"
	"slices"
	"strings"
)

// Listing tracks segments applied locally. The table lock protects all access.
type Listing map[string]State

// State records the latest listing or upload generation and checkpoint coverage.
type State struct {
	Generation uint64
	covered    bool
}

// Unseen marks known segments and returns the names still to read.
// A nil listing requests the complete, sorted set for checkpoint replay.
func (l Listing) Unseen(ctx context.Context, entries []fs.DirEntry, generation uint64) ([]string, error) {
	ordered := true
	var names []string
	if len(l) == 0 {
		names = make([]string, 0, len(entries))
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".bin") {
			continue
		}
		if l == nil {
			ordered = ordered && (len(names) == 0 || names[len(names)-1] < name)
		} else if state, ok := l[name]; ok {
			state.Generation = generation
			l[name] = state
			continue
		}
		names = append(names, name)
	}
	if !ordered {
		slices.Sort(names)
		names = slices.Compact(names)
	}
	return names, nil
}

// Sweep forgets missing segments after a full scan and counts those held by pins.
func (l Listing) Sweep(generation uint64, versioned bool) int {
	held := 0
	for name, state := range l {
		switch {
		case state.Generation != generation:
			delete(l, name)
		case state.covered && versioned:
			held++
		}
	}
	return held
}

// Cover marks the segments included in a checkpoint.
func (l Listing) Cover(names []string) {
	for _, name := range names {
		// Covered names can already be pruned. Preserve the generation
		// of uploads that completed after the listing was captured.
		state := l[name]
		state.covered = true
		l[name] = state
	}
}

// Covers reports whether every named segment is known locally.
func (l Listing) Covers(names []string) bool {
	for _, name := range names {
		if _, ok := l[name]; !ok {
			return false
		}
	}
	return true
}
