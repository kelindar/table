package main

import (
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
)

func TestQuick(t *testing.T) {
	var names []string
	cases(nil, func(name string, _ func(int), _ ...int) {
		require.LessOrEqual(t, len(name), 20)
		require.Equal(t, 1, strings.Count(name, "/"))
		names = append(names, name)
	})
	require.NotEmpty(t, names)
	withFixture(func(f *fixture) {
		var ran []string
		cases(f, func(name string, op func(int), batch ...int) {
			ran = append(ran, name)
			t.Run(name, func(t *testing.T) {
				if len(batch) > 0 {
					require.Positive(t, batch[0])
				}
				op(1)
				require.NoError(t, f.store.Flush(f.ctx))
			})
		})
		require.Equal(t, names, ran)
	})
}
