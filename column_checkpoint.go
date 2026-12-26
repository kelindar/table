package table

import (
	"errors"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
)

// Keep the original encoding for tiny shards and when the column frame
// would exceed the existing object limit. The manifest and GC are unchanged.
func (t *Table) packCheckpoint(c diskCheckpoint) ([]byte, error) {
	if n := len(c.Records); n >= 32 && n <= 1<<16 {
		data, err := checkpoint.PackColumns(c, t.fields)
		if !errors.Is(err, ErrTooLarge) && int64(len(data)) <= t.store.options.MaxObjectBytes {
			return data, err
		}
	}
	for id, r := range c.Records {
		if r.Base == nil {
			continue
		}
		var raw row.Payload
		if err := raw.LoadRecord(r, t.fields); err != nil {
			return nil, err
		}
		r.Payload, r.Base = raw.Compress(), nil
		c.Records[id] = r
	}
	return codec.Pack(objectCheckpoint, c)
}
