package integration

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/s3/mock"
	api "github.com/kelindar/table"
	"github.com/kelindar/table/internal/waltest"
	"github.com/stretchr/testify/require"
)

// Hold the first segment until later uploads have overtaken it.
type uploadDelay struct {
	first   atomic.Bool
	release chan struct{}
}

func newUploadDelay() *uploadDelay {
	return &uploadDelay{release: make(chan struct{})}
}

func (d *uploadDelay) handle(_ *mock.Server, _ http.ResponseWriter, req *http.Request) bool {
	if req.Method != http.MethodPut || !strings.Contains(req.URL.Path, "/segments/") || d.first.Swap(true) {
		return false
	}
	select {
	case <-d.release:
		return false
	case <-req.Context().Done():
		return true
	}
}

const (
	crashURI       = "s3://table-test/group-crash"
	crashLocal     = "local"
	crashUploading = "uploading"
)

func crashLedger(ctx context.Context, t *testing.T, dir, url, mode string) (map[string]string, map[string]string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGroupCrash$")
	cmd.Env = append(os.Environ(), "TABLE_CRASH_DIR="+dir, "TABLE_CRASH_URL="+url, "TABLE_CRASH_MODE="+mode)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	ledger := waltest.ReadLedger(out, 512, cmd.Process.Kill, t.Log)
	err = cmd.Wait()
	require.True(t, ledger.Killed, "writer exited before kill: %v %s", err, stderr.String())
	require.Error(t, err)
	require.NoError(t, ctx.Err())
	require.NotContains(t, stderr.String(), "DATA RACE")
	return ledger.Local, ledger.Remote
}

func runCrashWriter(t *testing.T, dir string) {
	bucket := testBucketAt(os.Getenv("TABLE_CRASH_URL"))
	uploading := os.Getenv("TABLE_CRASH_MODE") == crashUploading
	interval := time.Hour
	if uploading {
		interval = time.Millisecond
	}
	store := mustStore(t, crashURI, api.WithBucket(bucket), api.WithWAL(dir), api.WithFlushInterval(interval))
	ctx := t.Context()
	items := mustOpen(ctx, t, store, "items", testSchema())
	var wg sync.WaitGroup
	for worker := range 32 {
		wg.Go(func() { writeCrashRows(t, items, worker, uploading) })
	}
	wg.Wait()
}

func writeCrashRows(t *testing.T, items *api.Table, worker int, uploading bool) {
	ctx := t.Context()

	for seq := range 100 {
		value := fmt.Sprintf("%d-%d", worker, seq)
		id := ""
		if seq%2 == 0 {
			id = "custom-" + value
		}
		row, receipt := items.Write(ctx, id, func(row *api.Row) error { return row.Set(nameField, value) })
		if row.ID() == "" {
			t.Error(receipt.Wait())
			return
		}
		fmt.Println("ACK", row.ID(), value)
		if uploading && seq%32 == 0 {
			if err := receipt.Wait(); err != nil {
				t.Error(err)
				return
			}
			fmt.Println("S3", row.ID())
		}
	}
}
