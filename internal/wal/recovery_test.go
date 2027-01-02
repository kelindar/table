package wal

import (
	"context"
	"io/fs"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWALValidation(t *testing.T) {
	_, defs, err := schema.Compile(map[string]string{"name": "TEXT"})
	require.NoError(t, err)
	r := Recovery{Fields: defs, MaxValueBytes: 5, BatchLimit: 4096, MaxPendingBytes: 4096}
	valid := row.Mutation{ID: "row", Stamp: codec.Stamp{Physical: 1, Actor: "writer"}, Existence: row.Visible, Field: "name", Value: schema.Cell{Type: schema.Text, Text: "valid"}}
	for name, edit := range map[string]func(*row.Mutation){
		"row ID":                func(m *row.Mutation) { m.ID = "bad/id" },
		"clock":                 func(m *row.Mutation) { m.Stamp.Physical = 0 },
		"missing actor":         func(m *row.Mutation) { m.Stamp.Actor = "" },
		"field":                 func(m *row.Mutation) { m.Field = "missing" },
		"mismatched field type": func(m *row.Mutation) { m.Value.Type = schema.Real },
		"length":                func(m *row.Mutation) { m.Value.Text = "longer" },
		"existence":             func(m *row.Mutation) { m.Existence = row.Deleted + 1 },
	} {
		t.Run(name, func(t *testing.T) {
			m := valid
			edit(&m)
			payload, err := codec.Pack(codec.MutationKind, m)
			require.NoError(t, err)
			// Reject before the row lookup or reservation.
			item, changed, err := r.Prepare(payload, nil)
			assert.ErrorIs(t, err, row.ErrInvalidSegment)
			assert.False(t, changed)
			assert.Zero(t, item)
		})
	}
}

func TestReplayLimits(t *testing.T) {
	m := row.Mutation{ID: "row", Stamp: codec.Stamp{Physical: 1, Actor: "writer"}, Existence: row.Visible, Values: map[string]schema.Cell{}}
	r := Recovery{BatchLimit: 4096, MaxPendingBytes: 4096}
	log := new(Log)
	payload, size, err := log.Encode(m, 0, r.BatchLimit)
	require.NoError(t, err)
	assert.Equal(t, int64(len(payload)), size)
	_, _, err = (*Log)(nil).Encode(m, 0, 1)
	assert.ErrorIs(t, err, store.ErrTooLarge)
	record := func(string) (codec.Record, error) { return codec.Record{}, nil }
	item, changed, err := r.Prepare(payload, record)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, m, item.Mutation)
	assert.Equal(t, size, item.Size)
	_, _, err = r.Prepare(payload[:1], nil)
	assert.ErrorContains(t, err, "decode WAL")
	r.MaxPendingBytes = 1
	_, _, err = r.Prepare(payload, record)
	assert.ErrorContains(t, err, "pending bytes")
	r.BatchLimit = 1
	_, _, err = r.Prepare(payload, record)
	assert.ErrorContains(t, err, "segment limit")
	_, changed, err = r.Prepare(payload, func(string) (codec.Record, error) { return codec.Record{Existence: m.Stamp}, nil })
	assert.NoError(t, err)
	assert.False(t, changed)
}

func TestReplayDrain(t *testing.T) {
	log, err := Open(t.TempDir(), "replay", "limits")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, log.Close()) })
	var positions []Position
	for _, value := range []string{"a", "b", "c", "d"} {
		pos, err := log.Append([]byte(value))
		require.NoError(t, err)
		positions = append(positions, pos)
	}
	require.NoError(t, log.TrimPending(4, 3, positions[3], 2, nil))
	require.NoError(t, log.TrimPending(1, 3, positions[3], 2, func(i int) Position { return positions[2-i] }))
	var pending int
	var applied string
	apply := func(_ Position, payload []byte) error {
		if pending > 0 {
			return fs.ErrInvalid
		}
		pending++
		applied += string(payload)
		return nil
	}
	drain := func(context.Context) error { pending = 0; return nil }
	require.NoError(t, log.Recover(t.Context(), apply, drain, &pending, fs.ErrInvalid))
	assert.Equal(t, "bcd", applied)
	err = log.Recover(t.Context(), apply, func(context.Context) error { return fs.ErrPermission }, &pending, fs.ErrInvalid)
	assert.ErrorIs(t, err, fs.ErrPermission)
}
