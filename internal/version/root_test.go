package version

import (
	"testing"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/require"
)

const (
	testHeadID  = "head"
	testIndexID = "index"
)

func TestRootUpgrade(t *testing.T) {
	data, err := codec.Pack(11, struct {
		Head            checkpoint.Pointer
		Last            uint64
		Index, Coverage checkpoint.Pointer
	}{checkpoint.Pointer{ID: testHeadID}, 5, checkpoint.Pointer{ID: testIndexID, Parts: 1}, checkpoint.Pointer{ID: "coverage", Parts: 2}})
	require.NoError(t, err)
	var root Root[uint64]
	require.True(t, root.decode(data))
	require.True(t, root.validIndex())
	require.EqualValues(t, 5, root.Last)
	require.EqualValues(t, 2, root.Coverage.Parts)
	require.Zero(t, root.Released)
	data, err = codec.Pack(11, struct {
		Head            checkpoint.Pointer
		Last            uint64
		Index, Coverage checkpoint.Pointer
		Released        uint64
	}{root.Head, root.Last, root.Index, root.Coverage, 2})
	require.NoError(t, err)
	require.True(t, root.decode(data))
	require.EqualValues(t, 2, root.PendingRelease())
}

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
			root, ok := DecodeRoot[number](want)
			require.True(t, ok)
			require.Equal(t, tc.root, root)
		})
	}
	old, err := codec.Pack(8, struct {
		Head  checkpoint.Pointer
		Last  number
		Index checkpoint.Pointer
	}{head, 3, index})
	require.NoError(t, err)
	root, ok := DecodeRoot[number](old)
	require.True(t, ok)
	require.Equal(t, Root[number]{Head: head, Last: 3, Index: index}, root)
	require.Zero(t, root.PendingRelease())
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
