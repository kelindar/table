package integration

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"

	"github.com/kelindar/s3/mock"
)

type requestFault struct {
	current atomic.Pointer[failRequest]
}

func (f *requestFault) handle(_ *mock.Server, w http.ResponseWriter, req *http.Request) bool {
	current := f.current.Load()
	if current == nil || !current.matches(req) {
		return false
	}
	if current.cancel != nil {
		current.cancel()
		<-req.Context().Done()
		return true
	}
	http.Error(w, "injected request failure", http.StatusInternalServerError)
	return true
}

func (f *requestFault) fail(method, path string, query int) {
	f.current.Store(&failRequest{method: method, path: path, query: query})
}

type failRequest struct {
	method string
	path   string
	query  int
	cancel context.CancelFunc
}

func (f failRequest) matches(req *http.Request) bool {
	target, err := url.QueryUnescape(req.URL.Path + "?" + req.URL.RawQuery)
	if err != nil || (f.method != "" && req.Method != f.method) || !strings.Contains(target, f.path) {
		return false
	}
	return f.query == 0 || (f.query > 0 && req.URL.RawQuery != "") || (f.query < 0 && req.URL.RawQuery == "")
}
