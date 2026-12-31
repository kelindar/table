package integration

import (
	"context"
	"net/http"
	"strings"

	"github.com/kelindar/s3/mock"
	api "github.com/kelindar/table"
)

// Allow a caller to stop waiting while the original receipt is still live.
func waitReceipt(ctx context.Context, r api.Receipt) error {
	done := make(chan error, 1)
	go func() { done <- r.Wait() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type openBarrier struct {
	entered, release chan struct{}
}

func newOpenBarrier() *openBarrier {
	return &openBarrier{entered: make(chan struct{}), release: make(chan struct{})}
}

func (b *openBarrier) handle(_ *mock.Server, _ http.ResponseWriter, req *http.Request) bool {
	if !strings.Contains(req.URL.Query().Get("prefix"), "/tables/more/segments") {
		return false
	}
	close(b.entered)
	select {
	case <-b.release:
		return false
	case <-req.Context().Done():
		return true
	}
}
