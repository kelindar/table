// Package heap orders slices in place for bounded and lazy result sets.
package heap

import "iter"

// Init heapifies values in linear time. Less compares indices in values.
func Init[T any](values []T, less func(i, j int) bool) {
	for i := len(values)/2 - 1; i >= 0; i-- {
		Down(values, i, less)
	}
}

// Down restores heap order after replacing the root of a subtree.
func Down[T any](values []T, i int, less func(i, j int) bool) {
	for i < len(values)/2 {
		child := 2*i + 1
		if child+1 < len(values) && less(child+1, child) {
			child++
		}
		if !less(child, i) {
			return
		}
		values[i], values[child] = values[child], values[i]
		i = child
	}
}

// Ordered yields the smallest item first, leaving unrequested items unordered.
func Ordered[T any](values []T, less func(i, j int) bool) iter.Seq[T] {
	return func(yield func(T) bool) {
		Init(values, less)
		for h := values; len(h) > 0 && yield(h[0]); {
			last := len(h) - 1
			h[0], h[last] = h[last], h[0]
			h = h[:last]
			Down(h, 0, less)
		}
	}
}
