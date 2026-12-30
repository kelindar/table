package segment

import (
	"context"
	"io/fs"
	"slices"
	"testing"
	"testing/fstest"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/require"
)

type listing struct {
	store.Objects
	entries []fs.DirEntry
	err     error
}

func (s listing) List(context.Context, string) ([]fs.DirEntry, error) {
	return s.entries, s.err
}

func TestNames(t *testing.T) {
	files := fstest.MapFS{"a.bin": {}, "z.bin": {}, "ignored.txt": {}, "directory/file": {}}
	entries, err := files.ReadDir(".")
	require.NoError(t, err)
	entries = append(entries, entries[0])
	slices.Reverse(entries)
	r := Reader{Objects: listing{entries: entries}}
	names, err := r.Names(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"a.bin", "z.bin"}, names)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = r.Names(ctx)
	require.ErrorIs(t, err, context.Canceled)
	r.Objects = listing{err: fs.ErrPermission}
	_, err = r.Names(t.Context())
	require.ErrorIs(t, err, fs.ErrPermission)
}

func TestRead(t *testing.T) {
	ctx := t.Context()
	_, bucket := storetest.Bucket(t, nil)
	r := Reader{Objects: store.New(bucket, 8192), Prefix: "root", Table: "items", Hash: 1}
	key := store.Key(r.Prefix, r.Table, "segments/one.bin")
	_, err := r.Read(ctx, "one.bin")
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.NoError(t, r.Objects.Write(ctx, key, []byte("bad")))
	_, err = r.Read(ctx, "one.bin")
	require.Error(t, err)
	m := row.Mutation{ID: "row", Stamp: codec.Stamp{Physical: 1, Actor: "writer"}, Existence: row.Visible}
	seg := Segment[row.Mutation]{ID: "one", SchemaHash: 1, Mutations: []row.Mutation{m}}
	data, err := seg.Encode(100)
	require.NoError(t, err)
	require.NoError(t, r.Objects.Write(ctx, key, data))
	got, err := r.Read(ctx, "one.bin")
	require.NoError(t, err)
	require.Equal(t, seg.ID, got.ID)
	require.Len(t, got.Mutations, 1)
	require.Equal(t, m.Stamp, got.Mutations[0].Stamp)
	r.Hash++
	_, err = r.Read(ctx, "one.bin")
	require.ErrorIs(t, err, row.ErrInvalidSegment)
	r.Hash--
	seg.Mutations[0].ID = "bad/id"
	data, err = seg.Encode(100)
	require.NoError(t, err)
	require.NoError(t, r.Objects.Write(ctx, key, data))
	_, err = r.Read(ctx, "one.bin")
	require.ErrorIs(t, err, row.ErrInvalidSegment)
}
