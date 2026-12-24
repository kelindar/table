// Package search implements text matching and nearest-first result ordering.
package search

import (
	"container/heap"
	"iter"
	"regexp"
	"strings"
)

// Text compiles a case-sensitive substring or a whole-string wildcard pattern.
// Only * and ? have special meaning, including across line breaks.
func Text(pattern string) (func(string) bool, error) {
	if !strings.ContainsAny(pattern, "*?") {
		return func(s string) bool { return strings.Contains(s, pattern) }, nil
	}
	quoted := regexp.QuoteMeta(pattern)
	quoted = strings.ReplaceAll(quoted, `\*`, ".*")
	quoted = strings.ReplaceAll(quoted, `\?`, ".")
	re, err := regexp.Compile("(?s)^" + quoted + "$")
	if err != nil {
		return nil, err
	}
	return re.MatchString, nil
}

// Hit keeps the immutable compressed payload, never the decoded vector.
type Hit struct {
	ID       string
	Payload  []byte
	Distance float64
}

// Nearest consumes hits in place. Heap construction is linear, and each
// requested result costs log(n). An early break leaves the rest unordered.
func Nearest(hits []Hit) iter.Seq[Hit] {
	return func(yield func(Hit) bool) {
		h := ranking(hits)
		heap.Init(&h)
		for len(h) > 0 {
			if !yield(heap.Pop(&h).(Hit)) {
				return
			}
		}
	}
}

type ranking []Hit

func (h ranking) Len() int { return len(h) }
func (h ranking) Less(i, j int) bool {
	if h[i].Distance == h[j].Distance {
		return h[i].ID < h[j].ID
	}
	return h[i].Distance < h[j].Distance
}
func (h ranking) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *ranking) Push(x any)   { *h = append(*h, x.(Hit)) }
func (h *ranking) Pop() any {
	a := *h
	last := a[len(a)-1]
	*h = a[:len(a)-1]
	return last
}
