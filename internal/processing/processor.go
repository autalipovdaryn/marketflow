package processing

import (
	"context"
	"log/slog"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/market"
)

type Processor struct {
	log       *slog.Logger
	updates   chan domain.PriceUpdate
	store     *market.Store
	validator Validator
}

func New(updates chan domain.PriceUpdate, store *market.Store, validator Validator, log *slog.Logger) *Processor {
	return &Processor{
		log:       log,
		updates:   updates,
		store:     store,
		validator: validator,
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

			if err := p.validator.Validate(update); err != nil {
				p.log.Warn(
					"invalid price update",
					slog.String("pair", string(update.Pair)),
					slog.String("exchange", string(update.Exchange)),
					slog.Float64("price", update.Price),
					slog.Time("timestamp", update.Timestamp),
					slog.Any("error", err),
				)
				continue
			}

			p.store.Update(update)
		}
	}
}
