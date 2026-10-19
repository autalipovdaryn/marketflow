package postgres

import (
	"context"
	"fmt"
	"time"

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

func (r *repository) History(
	ctx context.Context,
	exchange domain.Exchange,
	pair domain.Pair,
	from time.Time,
	to time.Time,
	limit int,
	offset int,
) ([]domain.PriceUpdate, error) {
	const op = "storage.postgres.History"

	stmt := `SELECT exchange, pair, price, event_time
FROM price_updates
WHERE exchange = $1
  AND pair = $2
  AND event_time >= $3
  AND event_time <= $4
ORDER BY event_time ASC, id ASC
LIMIT $5
OFFSET $6;
	`

	rows, err := r.pool.Query(ctx, stmt, exchange, pair, from, to, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	defer rows.Close()

	result := make([]domain.PriceUpdate, 0)
	for rows.Next() {
		var update domain.PriceUpdate
		if err := rows.Scan(
			&update.Exchange,
			&update.Pair,
			&update.Price,
			&update.Timestamp,
		); err != nil {
			return nil, fmt.Errorf("%s: %w", op, err)
		}

		result = append(result, update)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	return result, nil
}
