package version

import (
	"testing"

	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/storetest"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/require"
)

const (
	testHeadID  = "head"
	testIndexID = "index"
)

func TestRootBytes(t *testing.T) {
	type number uint64
	type live struct {
		Head            checkpoint.Pointer
		Last            number
		Index, Coverage checkpoint.Pointer
		Released, Swept number
	}
	head := checkpoint.Pointer{ID: testHeadID, Parts: 3}
	index := checkpoint.Pointer{ID: testIndexID, Parts: 2}
	coverage := checkpoint.Pointer{ID: "coverage", Parts: 1}
	for _, tc := range []struct {
		name string
		root Root[number]
		tag  byte
		wire any
	}{
		{"inline", Root[number]{Head: checkpoint.Pointer{ID: testHeadID}}, 4, testHeadID},
		{"manifest", Root[number]{Head: head}, 6, head},
		{"empty", Root[number]{Last: 1}, 11, live{Last: 1}},
		{"live", Root[number]{head, 5, index, coverage, 2, 1}, 11, live{head, 5, index, coverage, 2, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := codec.Pack(tc.tag, tc.wire)
			require.NoError(t, err)
			got, err := tc.root.Encode()
			require.NoError(t, err)
			current, err := codec.Pack(LiveRootTag, tc.root)
			require.NoError(t, err)
			require.Equal(t, current, got)
			decoded, ok := DecodeRoot[number](got)
			require.True(t, ok)
			require.Equal(t, tc.root, decoded)
			_, ok = DecodeRoot[number](want)
			require.False(t, ok)
		})
	}
	old, err := codec.Pack(8, struct {
		Head  checkpoint.Pointer
		Last  number
		Index checkpoint.Pointer
	}{head, 3, index})
	require.NoError(t, err)
	_, ok := DecodeRoot[number](old)
	require.False(t, ok)
}

func TestRootInvalid(t *testing.T) {
	for _, root := range []Root[uint64]{
		{Head: checkpoint.Pointer{ID: "../bad"}},
		{Last: 1, Released: 2},
		{Last: 1, Swept: 1},
		{Last: 1, Coverage: checkpoint.Pointer{ID: "cover", Parts: 1}},
	} {
		data, err := root.Encode()
		require.NoError(t, err)
		_, ok := DecodeRoot[uint64](data)
		require.False(t, ok)
	}
	_, ok := DecodeRoot[uint64](nil)
	require.False(t, ok)
}

func TestPublish(t *testing.T) {
	ctx := t.Context()
	_, bucket := storetest.Bucket(t, nil)
	objects := store.New(bucket, 8192)
	const key = "checkpoint.bin"
	root, tag, err := ReadRoot[uint64](ctx, objects, key)
	require.NoError(t, err)
	require.Empty(t, tag)
	root.Last = 1
	first, ok, err := root.Publish(ctx, objects, key, tag)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEmpty(t, first)
	root.Last++
	_, ok, err = root.Publish(ctx, objects, key, tag)
	require.NoError(t, err)
	require.False(t, ok)
	second, ok, err := root.Publish(ctx, objects, key, first)
	require.NoError(t, err)
	require.True(t, ok)
	root.Last++
	_, ok, err = root.Publish(ctx, objects, key, first)
	require.NoError(t, err)
	require.False(t, ok)
	got, tag, err := ReadRoot[uint64](ctx, objects, key)
	require.NoError(t, err)
	require.Equal(t, second, tag)
	require.Equal(t, uint64(2), got.Last)
	old, err := codec.Pack(4, "head")
	require.NoError(t, err)
	require.NoError(t, objects.Write(ctx, key, old))
	_, _, err = ReadRoot[uint64](ctx, objects, key)
	require.ErrorContains(t, err, "upgrade")
}
