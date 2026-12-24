package sql

import (
	"container/heap"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRanking(t *testing.T) {
	for _, desc := range []bool{true, false} {
		r := &ranking{desc: desc}
		for _, v := range []any{1.0, 3.0, nil, 2.0} {
			heap.Push(r, hit{key: v})
		}
		var got []any
		for r.Len() > 0 {
			got = append(got, heap.Pop(r).(hit).key)
		}
		if desc {
			assert.Equal(t, []any{nil, 1.0, 2.0, 3.0}, got)
		} else {
			assert.Equal(t, []any{3.0, 2.0, 1.0, nil}, got)
		}
	}
}
