package processing

import (
	"context"
	"log/slog"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type Processor struct {
	log     *slog.Logger
	updates chan domain.PriceUpdate
}

func New(updates chan domain.PriceUpdate, log *slog.Logger) *Processor {
	return &Processor{
		log:     log,
		updates: updates,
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

			// (we temporarily made a float for simplicity.)
			// TODO: change float64 -> Int64: update.Pair
			p.log.Debug("received price update", slog.String("pair", string(update.Pair)), slog.Float64("price", update.Price))
		}
	}
}
