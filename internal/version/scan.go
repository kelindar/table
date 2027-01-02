package version

import (
	"context"
	"errors"
	"io/fs"
	"path"
	"slices"
	"sync"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/upload"
)

// Keep the pin small even for a long tail. Segment names are sorted, so
// retaining the inclusive range may only defer deletion of extra segments.
type scanPin struct {
	Head        checkpoint.Pointer
	First, Last string
	Until       int64
}

const (
	scanTag      = 20
	scanLifetime = 5 * time.Minute
)

// PinScan publishes a temporary reader without flushing or changing the
// version catalog. The reader must validate its head after publication.
func PinScan(ctx context.Context, objects store.Objects, dir string, view Snapshot) (context.Context, func(), error) {
	id, err := identity.New()
	if err != nil {
		return nil, nil, err
	}
	key := path.Join(dir, id)
	pin := scanPin{Head: view.Head}
	if n := len(view.Segments); n > 0 {
		pin.First, pin.Last = view.Segments[0], view.Segments[n-1]
	}
	if err := pin.write(ctx, objects, key); err != nil {
		return nil, nil, err
	}

	ctx, cancel := context.WithCancel(ctx)
	var renewal sync.WaitGroup
	renewal.Go(func() {
		for upload.Wait(ctx, scanLifetime/3) {
			if err := pin.write(ctx, objects, key); err != nil {
				cancel()
				return
			}
		}
	})
	return ctx, func() {
		cancel()
		renewal.Wait()
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		if err := objects.Delete(cleanup, key); err != nil {
			return // Expiry covers interrupted releases.
		}
	}, nil
}

func (p scanPin) write(ctx context.Context, objects store.Objects, key string) error {
	p.Until = time.Now().Add(scanLifetime).Unix()
	data, err := codec.Pack(scanTag, p)
	if err != nil {
		return err
	}
	return objects.Write(ctx, key, data)
}

func readScan(ctx context.Context, objects store.Objects, key string, names []string) (Generation, error) {
	var pin scanPin
	data, err := objects.Read(ctx, key)
	if errors.Is(err, fs.ErrNotExist) {
		return Generation{}, nil // Released since the listing.
	}
	if err != nil {
		return Generation{}, err
	}
	if err := codec.Unpack(scanTag, data, &pin); err != nil {
		return Generation{}, err
	}
	if pin.Until <= time.Now().Unix() {
		return Generation{}, objects.Delete(ctx, key)
	}
	start, _ := slices.BinarySearch(names, pin.First)
	names = names[start:]
	end, found := slices.BinarySearch(names, pin.Last)
	if found {
		end++
	}
	return Generation{Head: pin.Head, Segments: names[:end]}, nil
}

// RetainScans runs after publication. Either the pin is visible here or
// the reader's subsequent root check observes the new checkpoint.
func (plan *Retention[V]) RetainScans(ctx context.Context, objects store.Objects, dir string, storage checkpoint.Store) error {
	entries, err := objects.List(ctx, dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	var heads []checkpoint.Pointer
	for _, entry := range entries {
		pin, err := readScan(ctx, objects, path.Join(dir, entry.Name()), plan.Names)
		if err != nil {
			return err
		}
		heads = plan.Mark(heads, pin, nil)
	}
	return plan.markShards(ctx, storage, checkpoint.Pointer{}, checkpoint.Manifest{}, heads)
}
