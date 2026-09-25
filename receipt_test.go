package table

import (
	"context"
	"errors"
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

func TestReceiptTimeout(t *testing.T) {
	receipt := newReceipt()
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()

	assert.ErrorIs(t, receipt.Wait(ctx), context.DeadlineExceeded)
	assert.Nil(t, receipt.result.Load())
	receipt.finish(nil)
	assert.NoError(t, receipt.Wait(context.Background()))
}
