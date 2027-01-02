package store

import (
	"math"
	"runtime/debug"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMemoryPercent(t *testing.T) {
	_, err := MemoryPercent("101%")
	assert.Error(t, err)
	old := debug.SetMemoryLimit(128<<20 + 13)
	defer debug.SetMemoryLimit(old)
	for _, tc := range []struct {
		input string
		want  int64
	}{
		{"0%", 0}, {"1%", 1342177}, {"20%", 26843548}, {"100%", 134217741},
	} {
		got, err := MemoryPercent(tc.input)
		require.NoError(t, err)
		assert.Equal(t, tc.want, got)
	}
	assert.EqualValues(t, 128<<20+13, debug.SetMemoryLimit(-1))
}

func TestCgroupLimit(t *testing.T) {
	assert.EqualValues(t, 100, cgroupLimit(fstest.MapFS{}, 100))
	files := fstest.MapFS{
		"sys/fs/cgroup/memory.max":                       {Data: []byte("max\n")},
		"sys/fs/cgroup/team/memory.max":                  {Data: []byte("400\n")},
		"sys/fs/cgroup/team/app/memory.max":              {Data: []byte("800\n")},
		"sys/fs/cgroup/memory/memory.limit_in_bytes":     {Data: []byte("900\n")},
		"sys/fs/cgroup/memory/app/memory.limit_in_bytes": {Data: []byte("350\n")},
	}
	for _, tc := range []struct {
		groups string
		want   uint64
	}{
		{"invalid\n0::/team/app\n", 400},
		{"0::/\n", math.MaxInt64},
		{"5:cpu:/team\n4:memory:/app\n", 350},
		{"4:memory:/\n", 900},
		{"0::/team\n4:memory:/app\n", 350},
	} {
		files["proc/self/cgroup"] = &fstest.MapFile{Data: []byte(tc.groups)}
		assert.Equal(t, tc.want, cgroupLimit(files, math.MaxInt64))
		assert.EqualValues(t, 100, cgroupLimit(files, 100))
	}
}
