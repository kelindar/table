package checkpoint

import (
	"io/fs"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/require"
)

func TestBuild(t *testing.T) {
	for name, paged := range map[string]bool{"resident": false, "paged": true} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			s := testStore(t, 8192)
			build := s.Build
			if paged {
				build = s.BuildPaged
			}
			_, bucket := storetest.Bucket(t, nil)
			reader := segment.Reader{Objects: store.New(bucket, 8192), Table: "items", Hash: s.Hash, Fields: s.Fields, MaxValueBytes: s.MaxValueBytes}
			stamp := codec.Stamp{Physical: 1, Actor: "writer"}
			seg := segment.Segment[row.Mutation]{ID: "new", SchemaHash: s.Hash, Mutations: []row.Mutation{
				{ID: "a", Stamp: stamp, Existence: row.Visible},
				{ID: "b", Stamp: stamp, Existence: row.Visible},
			}}
			data, err := seg.Encode(100)
			require.NoError(t, err)
			require.NoError(t, reader.Objects.Write(ctx, store.Key("", reader.Table, "segments/new.bin"), data))

			// A covered segment may already have been pruned.
			previous := Manifest{Meta: codec.Checkpoint{SchemaHash: s.Hash, Records: make(map[string]codec.Record), Coverage: []string{"old.bin"}}}
			next := Manifest{Meta: codec.Checkpoint{SchemaHash: s.Hash}}
			names := []string{"new.bin", "old.bin"}
			built, err := build(ctx, previous, next, names, reader)
			require.NoError(t, err)
			require.Equal(t, stamp, built.Meta.MaxClock)
			require.True(t, built.Meta.Records["a"].Exists)
			require.True(t, built.Meta.Records["b"].Exists)
			missing := []string{"missing.bin"}
			_, err = build(ctx, previous, next, missing, reader)
			require.ErrorIs(t, err, fs.ErrNotExist)

			// The first shard deliberately does not exist. Both rows hit the second.
			head, err := s.WriteManifest(ctx, *built)
			require.NoError(t, err)
			previous.Meta.Records = nil
			previous.Meta.MaxClock = stamp
			previous.Shards = []Shard{{End: 0, ID: "untouched"}, {End: ^uint64(0), ID: head.ID}}
			built, err = build(ctx, previous, next, names, reader)
			require.NoError(t, err)
			require.Len(t, built.Shards, 2)
			require.Equal(t, previous.Shards[0], built.Shards[0])
			require.NotEqual(t, head.ID, built.Shards[1].ID)
			_, err = build(ctx, previous, next, missing, reader)
			require.ErrorIs(t, err, fs.ErrNotExist)
			previous.Shards[1].ID = "missing"
			_, err = build(ctx, previous, next, names, reader)
			require.ErrorIs(t, err, fs.ErrNotExist)
		})
	}
}
