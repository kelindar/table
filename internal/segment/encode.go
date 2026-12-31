package segment

import (
	"errors"

	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/store"
)

// Encode assigns an immutable object ID and verifies the actual encoded size.
// The optional ID and encoding functions allow failures to be injected before
// the caller publishes any batch.
func Encode[T any](seg Segment[T], size, limit int64, newID func() (string, error), encode func(Segment[T]) ([]byte, error)) (string, []byte, error) {
	if newID == nil {
		newID = identity.New
	}
	id, err := newID()
	if err != nil {
		return "", nil, err
	}
	seg.ID = id
	var data []byte
	if encode != nil {
		data, err = encode(seg)
	} else {
		data, err = seg.Encode(size)
	}
	switch {
	case err != nil:
		return "", nil, err
	case int64(len(data)) > limit:
		return "", nil, store.ErrTooLarge
	}
	return id, data, nil
}

// Batches partitions a queue by size, retrying with smaller groups when
// an encoded object exceeds the estimate. Publish all returned batches
// together so an error leaves the original queue intact for retry.
func Batches[T, B any](out []B, queue []T, limit int64, sizeOf func(*T) int64, prepare func([]T, int64, int) (B, error)) ([]B, error) {
	batches := out
	maxItems := len(queue)
	for len(queue) > 0 {
		end, size := Prefix(min(len(queue), maxItems), limit, func(i int) int64 { return sizeOf(&queue[i]) })
		b, err := prepare(queue[:end:end], size, len(batches))
		if err != nil {
			if end > 1 && errors.Is(err, store.ErrTooLarge) {
				maxItems = end / 2
				continue
			}
			clear(out[len(out):cap(out)])
			return out, err
		}
		batches = append(batches, b)
		queue = queue[end:]
	}
	return batches, nil
}
