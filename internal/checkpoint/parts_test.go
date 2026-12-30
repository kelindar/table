package checkpoint

import (
	"context"
	"io/fs"
	"testing"
	"testing/fstest"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type objects struct {
	data   map[string][]byte
	failAt int
}

func (o objects) Read(_ context.Context, key string) ([]byte, error) {
	data, ok := o.data[key]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return data, nil
}

func (o objects) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	if o.failAt > 0 && len(o.data) == o.failAt {
		return "", false, fs.ErrPermission
	}
	if _, ok := o.data[key]; ok {
		return "", false, nil
	}
	o.data[key] = data
	return "", true, nil
}

func (o objects) Delete(_ context.Context, key string) error {
	delete(o.data, key)
	return nil
}

func TestParts(t *testing.T) {
	ctx := t.Context()
	bucket := &objects{data: make(map[string][]byte)}
	p := Parts{Bucket: bucket, Dir: "tables/a/checkpoints", Limit: 16}
	const tag = 7
	const value = "a multipart checkpoint"
	head, err := p.Write(ctx, tag, value)
	require.NoError(t, err)
	require.Greater(t, head.Parts, uint32(1))
	assert.Contains(t, bucket.data, p.Dir+"/"+head.Part(0))
	data, err := p.Read(ctx, head)
	require.NoError(t, err)
	var got string
	require.NoError(t, codec.Unpack(tag, data, &got))
	assert.Equal(t, value, got)
	assert.ErrorIs(t, p.Create(ctx, head.Part(0), nil), ErrConflict)
	// A failed second upload must leave the first generation intact.
	bucket.failAt = len(bucket.data) + 1
	_, err = p.Write(ctx, tag, value)
	assert.ErrorIs(t, err, fs.ErrPermission)
	assert.Len(t, bucket.data, int(head.Parts))
	p.Discard(ctx, head)
	assert.Empty(t, bucket.data)
	_, err = p.Read(ctx, head)
	assert.ErrorIs(t, err, fs.ErrNotExist)
}

func TestCollect(t *testing.T) {
	const head = "aaaaaaaaaaaaaaaaaaaaaQ"
	const shard = "bbbbbbbbbbbbbbbbbbbbbg"
	const stale = "cccccccccccccccccccccw.2.bin"
	files := fstest.MapFS{head + ".bin": {}, shard + ".bin": {}, stale: {}, "unknown.bin": {}}
	entries, err := files.ReadDir(".")
	require.NoError(t, err)
	bucket := objects{data: map[string][]byte{}}
	for name := range files {
		bucket.data["objects/"+name] = nil
	}
	p := Parts{Bucket: bucket, Dir: "objects"}
	live := map[string]int{}
	require.NoError(t, p.Collect(t.Context(), entries, live, Pointer{ID: head}, []Shard{{ID: shard}}))
	assert.NotContains(t, bucket.data, "objects/"+stale)
	assert.Len(t, bucket.data, 3)
	assert.Equal(t, map[string]int{head: 1, shard: 1}, live)
}
