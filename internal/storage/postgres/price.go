package postgres

import (
	"context"
	"fmt"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/jackc/pgx/v5"
)

func (r *repository) WriteBatch(ctx context.Context, updates []domain.PriceUpdate) error {
	const op = "storage.postgres.WriteBatch"

	if len(updates) == 0 {
		return nil
	}

	rows := make([][]any, 0, len(updates))

	for _, update := range updates {
		rows = append(rows, []any{update.Exchange, update.Pair, update.Price, update.Timestamp})
	}

	count, err := r.pool.CopyFrom(ctx, pgx.Identifier{"price_updates"}, []string{"exchange", "pair", "price", "event_time"}, pgx.CopyFromRows(rows))
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	if count != int64(len(updates)) {
		return fmt.Errorf("%s: expected to insert %d rows, inserted %d", op, len(updates), count)
	}

	return nil
}
