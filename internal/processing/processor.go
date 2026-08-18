package processing

import (
	"context"
	"log/slog"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/market"
)

type Processor struct {
	log     *slog.Logger
	updates chan domain.PriceUpdate
	store   *market.Store
}

func New(updates chan domain.PriceUpdate, store *market.Store, log *slog.Logger) *Processor {
	return &Processor{
		log:     log,
		updates: updates,
		store:   store,
	}
}

func (p *Processor) Start(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case update, ok := <-p.updates:
			if !ok {
				return
			}
			p.store.Update(update)

			// (we temporarily made a float for simplicity.)
			// TODO: change float64 -> Int64: update.Pair
			p.log.Debug("received price update", slog.String("pair", string(update.Pair)), slog.Float64("price", update.Price), slog.String("exchange", string(update.Exchange)))
		}
	}
}
