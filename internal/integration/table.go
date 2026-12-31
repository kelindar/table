package integration

import (
	"context"
	"testing"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/require"
)

func writeValues(ctx context.Context, t *testing.T, table *api.Table, id string, values map[string]any) (api.Row, api.Receipt) {
	t.Helper()
	row, receipt := table.Write(ctx, id, func(row *api.Row) error {
		for field, value := range values {
			if err := row.Set(field, value); err != nil {
				return err
			}
		}
		return nil
	})
	if row.ID() == "" {
		require.NoError(t, receipt.Wait())
		t.Fatal("write succeeded without a row ID")
	}
	return row, receipt
}
