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

			p.log.Debug("received price update", slog.String("pair", string(update.Pair)), slog.Int64("price", update.Price))
		}
	}
}
