package segment

import (
	"context"
	"fmt"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"testing"
	"testing/fstest"
)

func TestListing(t *testing.T) {
	const knownFile = "known.bin"
	const concurrentFile = "concurrent.bin"
	const removedFile = "removed.bin"
	const newFile = "new.bin"
	files := fstest.MapFS{knownFile: {}, newFile: {}, "ignored": {}, "sub/file.bin": {}}
	entries, err := files.ReadDir(".")
	require.NoError(t, err)
	seen := Listing{knownFile: {}, removedFile: {}, concurrentFile: {Generation: 1}}
	seen.Cover([]string{knownFile, concurrentFile})
	names, err := seen.Unseen(t.Context(), entries, 1)
	require.NoError(t, err)
	assert.Equal(t, []string{newFile}, names)
	assert.False(t, seen.Covers([]string{newFile}))
	assert.True(t, seen.Covers([]string{knownFile, removedFile}))
	assert.Equal(t, 2, seen.Sweep(1, true))
	assert.NotContains(t, seen, removedFile)
	assert.Contains(t, seen, concurrentFile)
	assert.Zero(t, seen.Sweep(1, false))
}

func BenchmarkSegmentNames(b *testing.B) {
	for _, count := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprintf("segments-%d", count), func(b *testing.B) {
			files := make(fstest.MapFS, count)
			for i := range count {
				name := fmt.Sprintf("s%06d.bin", i)
				files[name] = &fstest.MapFile{}
			}
			entries, err := files.ReadDir(".")
			require.NoError(b, err)
			reader := Reader{Objects: listing{entries: entries}}

			b.ReportAllocs()
			for b.Loop() {
				if _, err := reader.Names(context.Background()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func FuzzObjectUnpack(f *testing.F) {
	data, err := codec.Pack(Kind, Segment[row.Mutation]{ID: "seed"})
	require.NoError(f, err)
	f.Add(data)
	f.Add([]byte("bad"))
	f.Fuzz(func(t *testing.T, data []byte) {
		var decoded Segment[row.Mutation]
		if err := codec.Unpack(Kind, data, &decoded); err == nil {
			require.NoError(t, codec.Validate(Kind, data))
		}
	})
}

func TestListingOrder(t *testing.T) {
	entries, err := fstest.MapFS{"second.bin": {}, "first.bin": {}, "c.bin/sub": {}, "ignore": {}}.ReadDir(".")
	require.NoError(t, err)
	names, err := Listing(nil).Unseen(t.Context(), append(entries, entries[1]), 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"first.bin", "second.bin"}, names)
}
