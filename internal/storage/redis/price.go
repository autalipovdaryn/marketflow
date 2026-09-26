package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/redis/go-redis/v9"
)

func (r *repository) SetLatest(ctx context.Context, update domain.PriceUpdate) error {
	const op = "storage.redis.SetLatest"

	data, err := json.Marshal(update)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	key := genKey(update.Exchange, update.Pair)

	if err = r.client.Set(ctx, key, data, 0).Err(); err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	return nil
}

func (r *repository) GetLatest(ctx context.Context, exchange domain.Exchange, pair domain.Pair) (domain.PriceUpdate, bool, error) {
	const op = "storage.redis.GetLatest"

	key := genKey(exchange, pair)

	data, err := r.client.Get(ctx, key).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return domain.PriceUpdate{}, false, nil
		}
		return domain.PriceUpdate{}, false, fmt.Errorf("%s: %w", op, err)
	}

	var update domain.PriceUpdate
	if err = json.Unmarshal(data, &update); err != nil {
		return domain.PriceUpdate{}, false, fmt.Errorf("%s: %w", op, err)
	}

	return update, true, nil
}

func genKey(exchange domain.Exchange, pair domain.Pair) string {
	return fmt.Sprintf("price:%s:%s", exchange, pair)
}
