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
	var names []string
	if len(l) == 0 {
		names = make([]string, 0, len(entries))
	}
	ordered := true
	var prev string
	for i, entry := range entries {
		switch {
		case i%256 == 0 && ctx.Err() != nil:
			return nil, ctx.Err()
		case entry.IsDir():
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".bin") {
			continue
		}
		if len(l) > 0 {
			if state, ok := l[name]; ok {
				state.Generation = generation
				l[name] = state
				continue
			}
		} else if name <= prev {
			ordered = false
		}
		prev = name
		names = append(names, name)
	}
	if !ordered {
		slices.Sort(names)
		names = slices.Compact(names)
	}
	return names, ctx.Err()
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
