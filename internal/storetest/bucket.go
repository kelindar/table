// Package storetest supplies fault injection and request accounting for storage tests.
package storetest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
)

// Bucket calls hook before each S3 request. Returning true bypasses the mock.
func Bucket(t testing.TB, hook func(*mock.Server, http.ResponseWriter, *http.Request) bool) (*mock.Server, *s3.Bucket) {
	t.Helper()
	server := mock.New("table-test", "us-east-1")
	t.Cleanup(server.Close)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if hook != nil && hook(server, w, req) {
			return
		}
		server.ServeHTTP(w, req)
	}))
	t.Cleanup(endpoint.Close)
	key := aws.DeriveKey(endpoint.URL, "access", "secret", "us-east-1", "s3")
	return server, s3.NewBucket(key, "table-test")
}

// LostResponse persists the first segment upload, then drops its HTTP response.
type LostResponse struct {
	intercepted atomic.Bool
	Entered     chan struct{}
	Release     chan struct{}
	Lost        chan struct{}
}

// NewLostResponse prepares a one-shot failure for Bucket.
func NewLostResponse() *LostResponse {
	return &LostResponse{Entered: make(chan struct{}), Release: make(chan struct{}), Lost: make(chan struct{})}
}

// Handle blocks until Release closes and signals Lost when the object is stored.
func (r *LostResponse) Handle(server *mock.Server, _ http.ResponseWriter, req *http.Request) bool {
	if req.Method != http.MethodPut || !strings.Contains(req.URL.Path, "/segments/") {
		return false
	}
	if !r.intercepted.CompareAndSwap(false, true) {
		return false
	}
	close(r.Entered)
	select {
	case <-r.Release:
	case <-req.Context().Done():
		return true
	}
	server.ServeHTTP(httptest.NewRecorder(), req)
	close(r.Lost)
	// Abort without writing an HTTP response, as if the connection had dropped.
	panic(http.ErrAbortHandler)
}

// Barrier pauses the first two schema puts before either can reach storage.
type Barrier struct {
	count   atomic.Int32
	Arrived chan struct{}
	Release chan struct{}
}

// NewBarrier configures how many arrivals can queue before the test observes them.
func NewBarrier(buffer int) *Barrier {
	return &Barrier{Arrived: make(chan struct{}, buffer), Release: make(chan struct{})}
}

// Handle reports arrivals and defers each matching request until Release closes.
func (b *Barrier) Handle(_ *mock.Server, _ http.ResponseWriter, req *http.Request) bool {
	if req.Method == http.MethodPut && strings.Contains(req.URL.Path, "/schema") {
		if b.count.Add(1) <= 2 {
			b.Arrived <- struct{}{}
			select {
			case <-b.Release:
			case <-req.Context().Done():
				return true
			}
		}
	}
	return false
}
