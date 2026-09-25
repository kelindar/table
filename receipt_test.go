package table

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestReceiptWait(t *testing.T) {
	receipt := newReceipt()
	want := errors.New("upload failed")
	receipt.finish(want)
	receipt.finish(nil)

	assert.ErrorIs(t, receipt.Wait(context.Background()), want)
	assert.ErrorIs(t, receipt.Wait(context.Background()), want)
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
	receipt.finish(nil)
	assert.NoError(t, receipt.Wait(context.Background()))
}

func TestReceiptConcurrent(t *testing.T) {
	receipt := newReceipt()
	want := errors.New("upload failed")
	var workers sync.WaitGroup
	for range 32 {
		workers.Go(func() {
			receipt.finish(want)
			assert.ErrorIs(t, receipt.Wait(context.Background()), want)
		})
	}
	workers.Wait()
}
