// Package filelock provides exclusive file locks released on process exit.
package filelock

import (
	"context"
	"errors"
	"os"
	"time"
)

// ErrBusy reports a conflicting lock held by another handle.
var ErrBusy = errors.New("directory is already open")

// Acquire waits for exclusive access. Close the returned file to release it.
func Acquire(ctx context.Context, name string) (*os.File, error) {
	f, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	for ctx.Err() == nil {
		switch err = Try(f); {
		case err == nil:
			return f, nil
		case !errors.Is(err, ErrBusy):
			return nil, errors.Join(err, f.Close())
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Millisecond):
		}
	}
	return nil, errors.Join(ctx.Err(), f.Close())
}
