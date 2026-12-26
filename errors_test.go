package table

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsNotFound(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil"},
		{name: "direct match", err: ErrNotFound, want: true},
		{name: "wrapped", err: fmt.Errorf("read: %w", ErrNotFound), want: true},
		{name: "joined", err: errors.Join(ErrClosed, ErrNotFound), want: true},
		{name: "same message", err: errors.New(ErrNotFound.Error())},
		{name: "invalid ID", err: ErrInvalidID},
		{name: "closed", err: ErrClosed},
		{name: "canceled", err: context.Canceled},
		{name: "deadline", err: context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, IsNotFound(test.err))
		})
	}
}
