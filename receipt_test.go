package table

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestReceiptWait(t *testing.T) {
	receipt := newReceipt()
	receipt.finish()
	receipt.finish()

	assert.NoError(t, receipt.Wait(context.Background()))
	assert.NoError(t, receipt.Wait(context.Background()))
}

func TestReceiptNil(t *testing.T) {
	var receipt *Receipt
	assert.NoError(t, receipt.Wait(context.Background()))
}

func TestReceiptTimeout(t *testing.T) {
	receipt := newReceipt()
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()

	assert.ErrorIs(t, receipt.Wait(ctx), context.DeadlineExceeded)
	select {
	case <-receipt.done:
		t.Fatal("receipt completed before upload")
	default:
	}
	receipt.finish()
	assert.NoError(t, receipt.Wait(context.Background()))
}

func TestReceiptConcurrent(t *testing.T) {
	receipt := newReceipt()
	var workers sync.WaitGroup
	for range 32 {
		workers.Go(func() {
			receipt.finish()
			assert.NoError(t, receipt.Wait(context.Background()))
		})
	}
	workers.Wait()
}
