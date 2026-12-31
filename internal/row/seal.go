package row

import (
	"errors"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
)

// Directory adopts the table records, moving packed rows to their index.
func Directory(records map[string]codec.Record, defs map[string]schema.Definition) (map[string]codec.Record, Index) {
	// Small directories without packed rows only need a count.
	var index Index
	for _, r := range records {
		if len(records) >= BlockRows || r.Base != nil {
			index = NewIndex(records, defs)
			if len(records) == 0 {
				records = make(map[string]codec.Record)
			}
			break
		}
		if r.Exists {
			index.Visible++
		}
	}
	return records, index
}

// Seal owns a frozen batch until the writer publishes it or abandons the view.
type Seal struct {
	Batch
	Done chan struct{}
	Err  error
}

// NextSeal freezes a full batch under the command lock. If a second
// batch fills up, the writer waits for the pending build.
func (x *Index) NextSeal(records map[string]codec.Record, defs map[string]schema.Definition, active bool, pending *Seal) (job *Seal, async bool) {
	async = active && len(records) < 2*x.Limit
	switch {
	case pending == nil:
		job = &Seal{Batch: x.Freeze(records, defs)}
		if async {
			job.Done = make(chan struct{})
		} else {
			job.Build(defs)
		}
		return job, async
	case async:
		return nil, false
	default:
		<-pending.Done
		return pending, false
	}
}

// Build packs the batch and wakes waiting writers before the builder
// reacquires the command lock.
func (j *Seal) Build(defs map[string]schema.Definition) {
	j.Err = j.Batch.Build(defs)
	if j.Done != nil {
		close(j.Done)
	}
}

// RetrySeal halves the batch size if a smaller block could fit.
func (x *Index) RetrySeal(err error) bool {
	if errors.Is(err, store.ErrTooLarge) && x.Limit > 1 {
		x.Limit /= 2
		return true
	}
	return false
}
