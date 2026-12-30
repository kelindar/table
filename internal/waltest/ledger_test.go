package waltest

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestLedger(t *testing.T) {
	out := strings.NewReader("ready\nACK a first\nACK b second\nS3 b\nACK c third\nACK d partial")
	var kills int
	var logs []any
	ledger := ReadLedger(out, 2, func() error { kills++; return nil }, func(args ...any) { logs = append(logs, args...) })
	assert.Equal(t, 1, kills)
	assert.True(t, ledger.Killed)
	assert.Equal(t, []any{"ready\n"}, logs)
	assert.Equal(t, map[string]string{"a": "first", "b": "second", "c": "third"}, ledger.Local)
	assert.Equal(t, map[string]string{"b": "second"}, ledger.Remote)
}
