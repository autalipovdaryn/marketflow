package processing

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type PriceBatchSink interface {
	WriteBatch(ctx context.Context, updates []domain.PriceUpdate) error
}

type BatchWriter struct {
	sink          PriceBatchSink
	batchSize     int
	flushInterval time.Duration

	persistedTotal atomic.Uint64
}

func NewBatchWriter(sink PriceBatchSink, batchSize int, flushInterval time.Duration) (*BatchWriter, error) {
	if sink == nil {
		return nil, errors.New("sink is nil")
	}

	if batchSize <= 0 {
		return nil, errors.New("batch size must be greater than zero")
	}

	if flushInterval <= 0 {
		return nil, errors.New("flush interval must be greater than zero")
	}

	return &BatchWriter{
		sink:          sink,
		batchSize:     batchSize,
		flushInterval: flushInterval,
	}, nil
}

func (w *BatchWriter) PersistedTotal() uint64 {
	return w.persistedTotal.Load()
}

func (w *BatchWriter) Start(ctx context.Context, updates <-chan domain.PriceUpdate) error {
	ticker := time.NewTicker(w.flushInterval)
	defer ticker.Stop()

	batch := make([]domain.PriceUpdate, 0, w.batchSize)

	flush := func(flushCtx context.Context) error {
		if len(batch) == 0 {
			return nil
		}

		toWrite := make([]domain.PriceUpdate, len(batch))
		copy(toWrite, batch)

		count := uint64(len(toWrite))

		if err := w.sink.WriteBatch(flushCtx, toWrite); err != nil {
			return err
		}

		w.persistedTotal.Add(count)

		batch = batch[:0]
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(
				context.Background(),
				time.Second,
			)

			err := flush(flushCtx)
			cancel()

			if err != nil {
				return err
			}

			return ctx.Err()

		case update, ok := <-updates:
			if !ok {
				return flush(ctx)
			}

			batch = append(batch, update)

			if len(batch) >= w.batchSize {
				if err := flush(ctx); err != nil {
					return err
				}
			}

		case <-ticker.C:
			if err := flush(ctx); err != nil {
				return err
			}
		}
	}
}
