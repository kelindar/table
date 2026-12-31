package row

import (
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/require"
)

func TestSealPressure(t *testing.T) {
	defs := map[string]schema.Definition{"n": {Kind: schema.Integer}}
	r := codec.Record{Exists: true, Fields: testFields("n"), Payload: []byte(`{"n":1}`)}
	records := map[string]codec.Record{"a": r, "b": r}
	_, small := Directory(records, defs)
	require.Equal(t, 2, small.Visible)
	x := NewIndex(records, defs)
	x.Limit = 2
	first, async := x.NextSeal(records, defs, true, nil)
	require.True(t, async)
	go first.Build(defs)
	wait, _ := x.NextSeal(records, defs, true, first)
	require.Nil(t, wait)
	records["c"], records["d"] = r, r
	job, async := x.NextSeal(records, defs, true, first)
	require.False(t, async)
	require.Same(t, first, job)
	require.NoError(t, job.Err)
	job.Install(records, &x)
	require.Len(t, x.Pages, 1)
	require.Len(t, records, 2)
	next, async := x.NextSeal(records, defs, true, nil)
	require.True(t, async)
	go next.Build(defs)
	<-next.Done
	require.NoError(t, next.Err)
	next.Install(records, &x)
	require.Len(t, x.Pages, 2)
	require.Empty(t, records)
	packed, ok := x.Lookup(records, "a")
	require.True(t, ok)
	tail, index := Directory(map[string]codec.Record{"a": packed}, defs)
	require.Empty(t, tail)
	require.Equal(t, 1, index.PackedLen())
}

func TestSealRetry(t *testing.T) {
	x := Index{Limit: BlockRows}
	require.True(t, x.RetrySeal(store.ErrTooLarge))
	require.Equal(t, BlockRows/2, x.Limit)
	require.False(t, x.RetrySeal(ErrInvalidSegment))
	x.Limit = 1
	require.False(t, x.RetrySeal(store.ErrTooLarge))
	bad := codec.Record{Payload: []byte("broken")}
	_, err := BuildBlock([]string{"bad"}, map[string]codec.Record{"bad": bad}, nil)
	require.Error(t, err)
}
