package table

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"testing"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/version"
	"github.com/stretchr/testify/require"
)

type interruptedUpgrade struct {
	objectStore
	key   string
	after bool
}

var errInterruptedUpgrade = errors.New("interrupted upgrade")

func (s interruptedUpgrade) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	if key == s.key && !s.after {
		return "", false, errInterruptedUpgrade
	}
	tag, ok, err := s.objectStore.Replace(ctx, key, etag, data)
	if key == s.key && ok {
		return "", false, errInterruptedUpgrade
	}
	return tag, ok, err
}

func TestMigrationRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, key string
		after     bool
	}{
		{"before root", "checkpoint.bin", false},
		{"after root", "checkpoint.bin", true},
		{"before schema", "schema.bin", false},
		{"after schema", "schema.bin", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			server, bucket := testBucket(t)
			server.SetRequestLogging(false)
			items := openShards(t, server.URL())
			scores := seedShards(t, items)
			raw, head, shards := legacyHistory(t, items)
			server.PutObject(items.key("checkpoint.bin"), raw)
			server.PutObject(items.key("schema.bin"), mustPackSchema(t, testSchema()))
			failed := mustStore(t, "s3://table-test/sharded", WithBucket(bucket), WithMaxObjectBytes(512))
			failed.storage = interruptedUpgrade{failed.storage, items.key(tc.key), tc.after}
			_, err := failed.Open(ctx, "items", nil)
			require.ErrorIs(t, err, errInterruptedUpgrade)
			t.Cleanup(func() { require.NoError(t, failed.Close(context.Background())) })

			peer := openShards(t, server.URL())
			checkMigration(t, peer, head, shards)
			again := openShards(t, server.URL())
			require.Zero(t, again.store.Stats().Puts)
			checkScores(t, ctx, again, scores)
			require.NoError(t, again.compact(ctx))
			for _, v := range []Version{1, 3} {
				checkScores(t, ctx, historical(t, again, v), scores)
			}
			_, err = again.Version(ctx, 2)
			require.ErrorIs(t, err, ErrNotFound)
			require.Equal(t, Version(4), pin(t, again))
		})
	}
}

func legacyHistory(t *testing.T, items *Table) ([]byte, checkpoint.Pointer, []checkpoint.Shard) {
	t.Helper()
	ctx := t.Context()
	root, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	m, err := items.readManifest(ctx, root.Head, keepFrames)
	require.NoError(t, err)
	require.NotEmpty(t, m.Shards)
	head, err := items.writeParts(ctx, checkpoint.ManifestTag, struct {
		Meta   diskCheckpoint
		Shards []checkpoint.Shard
	}{m.Meta, m.Shards})
	require.NoError(t, err)
	// The sealed page, tail and live table all share a pre-ParentID manifest.
	type group struct {
		Head     checkpoint.Pointer
		Segments []string
		Pins     []version.Boundary
	}
	page, err := items.writeParts(ctx, 13, []group{{Head: head, Pins: []version.Boundary{{Number: 1}}}})
	require.NoError(t, err)
	index, err := items.writeParts(ctx, 10, struct {
		Pages []version.Page
		Tail  []group
	}{[]version.Page{{Last: 2, Data: page}}, []group{{Head: head, Pins: []version.Boundary{{Number: 3}}}}})
	require.NoError(t, err)
	raw, err := codec.Pack(11, tableRoot{Head: head, Index: index, Last: 3, Released: 1, Swept: 1})
	require.NoError(t, err)
	return raw, head, m.Shards
}

func checkMigration(t *testing.T, peer *Table, head checkpoint.Pointer, shards []checkpoint.Shard) {
	t.Helper()
	ctx := t.Context()
	root, _, err := peer.readRoot(ctx)
	require.NoError(t, err)
	require.NotEqual(t, head, root.Head)
	require.Equal(t, Version(1), root.Swept)
	require.Equal(t, root.Swept, root.Released)
	manifest, err := peer.readParts(ctx, root.Head)
	require.NoError(t, err)
	var current checkpoint.Manifest
	require.NoError(t, codec.Unpack(checkpoint.ManifestTag, manifest, &current))
	require.Equal(t, shards, current.Shards)
	data, err := peer.readParts(ctx, root.Index)
	require.NoError(t, err)
	var catalog version.Catalog
	require.NoError(t, codec.Unpack(version.HistoryTag, data, &catalog))
	require.Equal(t, root.Head, catalog.Tail[0].Head)
	data, err = peer.readParts(ctx, catalog.Pages[0].Data)
	require.NoError(t, err)
	var sealed version.Groups
	require.NoError(t, codec.Unpack(version.PageTag, data, &sealed))
	require.Equal(t, root.Head, sealed[0].Head)
}

func TestMigrationRace(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	row, _ := writeValues(t, items, ctx, "", map[string]any{scoreField: 1})
	first := pin(t, items)
	root, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	raw, err := codec.Pack(11, root)
	require.NoError(t, err)
	server.PutObject(items.key("checkpoint.bin"), raw)
	server.PutObject(items.key("schema.bin"), mustPackSchema(t, testSchema()))

	// Retire the original catalog after the first opener read its root.
	a := mustStore(t, "s3://table-test/sharded", WithBucket(bucket))
	t.Cleanup(func() { require.NoError(t, a.Close(context.Background())) })
	var second Version
	a.storage = staleIndex{a.storage, items.key("checkpoints/" + root.Index.Part(0)), func() {
		peer := openShards(t, server.URL())
		writeValues(t, peer, ctx, row.ID(), map[string]any{scoreField: 2})
		second = pin(t, peer)
	}}
	got := mustOpen(ctx, t, a, "items", nil)
	require.Equal(t, Version(2), second)
	checkScores(t, ctx, historical(t, got, first), map[string]int64{row.ID(): 1})
	checkScores(t, ctx, historical(t, got, second), map[string]int64{row.ID(): 2})
}

func TestMigrationDamage(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	missing := checkpoint.Pointer{ID: "absent-migration-part", Parts: 1}
	invalid, err := items.writeParts(ctx, checkpoint.ManifestTag, uint8(1))
	require.NoError(t, err)
	groups := version.Groups{{Head: missing, Pins: []version.Boundary{{Number: 1}}}}
	broken, err := items.writeParts(ctx, version.PageTag, groups)
	require.NoError(t, err)
	for name, page := range map[string]checkpoint.Pointer{"missing page": missing, "invalid page": invalid, "missing page head": broken, "missing tail head": {}} {
		t.Run(name, func(t *testing.T) {
			c := version.Catalog{Tail: groups}
			if page.ID != "" {
				c = version.Catalog{Pages: []version.Page{{Last: 1, Data: page}}}
			}
			index, err := items.writeParts(ctx, version.HistoryTag, c)
			require.NoError(t, err)
			raw, err := codec.Pack(11, tableRoot{Index: index, Last: 1})
			require.NoError(t, err)
			server.PutObject(items.key("checkpoint.bin"), raw)
			_, _, err = items.readRoot(ctx)
			require.Error(t, err)
			got, err := items.store.storage.Read(ctx, items.key("checkpoint.bin"))
			require.NoError(t, err)
			require.Equal(t, raw, got)
		})
	}
	for _, root := range []tableRoot{{Head: invalid}, {Last: 1, Index: missing}, {Last: 1, Index: invalid}} {
		raw, err := codec.Pack(11, root)
		require.NoError(t, err)
		server.PutObject(items.key("checkpoint.bin"), raw)
		_, _, err = items.readRoot(ctx)
		require.Error(t, err)
	}
}

type failedPart struct {
	objectStore
	tag byte
}

func (s failedPart) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	if len(data) > 5 && data[5] == s.tag {
		return "", false, errInterruptedUpgrade
	}
	return s.objectStore.Create(ctx, key, data)
}

func TestMigrationUploads(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	seedShards(t, items)
	raw, head, shards := legacyHistory(t, items)
	server.PutObject(items.key("checkpoint.bin"), raw)
	storage := items.store.storage
	defer func() { items.store.storage = storage }()
	for _, tag := range []byte{checkpoint.ManifestTag, version.PageTag, version.HistoryTag} {
		items.store.storage = failedPart{storage, tag}
		_, _, err := items.readRoot(ctx)
		require.ErrorIs(t, err, errInterruptedUpgrade)
		got, err := storage.Read(ctx, items.key("checkpoint.bin"))
		require.NoError(t, err)
		require.Equal(t, raw, got)
	}
	items.store.storage = storage
	checkMigration(t, items, head, shards)
}

// Frozen mock S3 objects written by each release with seedShards. Pin 1 precedes
// an edit, pin 2 was released, pin 3 captures a delete. The live restore
// was flushed after compaction. Never regenerate with the current encoder.
func TestReleasedStorage(t *testing.T) {
	for _, release := range []string{"v0.1.0", "v0.6.2"} {
		t.Run(release, func(t *testing.T) {
			checkReleasedStorage(t, release)
		})
	}
}

func checkReleasedStorage(t *testing.T, release string) {
	t.Helper()
	var fixture struct {
		Objects map[string][]byte
		Scores  map[string]int64
		ID      string
	}
	data, err := os.ReadFile("testdata/" + release + ".json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &fixture))
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	for key, data := range fixture.Objects {
		server.PutObject(key, data)
	}
	deleted := maps.Clone(fixture.Scores)
	delete(deleted, fixture.ID)
	live := maps.Clone(fixture.Scores)
	live[fixture.ID] = 777
	check := func(items *Table) {
		t.Helper()
		checkScores(t, ctx, items, live)
		first := historical(t, items, 1)
		checkScores(t, ctx, first, fixture.Scores)
		// v0.1.0 wrote a separate name edit before the first pin.
		for _, view := range []*Table{first, items} {
			row, err := view.Read(ctx, fixture.ID)
			require.NoError(t, err)
			name, ok := row.Get[string]("name")
			require.Equal(t, release == "v0.1.0", ok)
			if ok {
				require.Equal(t, "original", name)
			}
		}
		_, err := items.Version(ctx, 2)
		require.ErrorIs(t, err, ErrNotFound)
		checkScores(t, ctx, historical(t, items, 3), deleted)
	}
	items := openShards(t, server.URL())
	check(items)
	require.Equal(t, Version(4), pin(t, items))
	require.NoError(t, items.compact(ctx))
	reopened := openShards(t, server.URL())
	check(reopened)
	checkScores(t, ctx, historical(t, reopened, 4), live)
}
