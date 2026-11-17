package processing

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/market"
)

type LatencyRecorder interface {
	Record(time.Duration)
}

type Processor struct {
	log       *slog.Logger
	updates   <-chan domain.PriceUpdate
	processed chan<- domain.PriceUpdate

	store        *market.Store
	deduplicator *Deduplicator
	validator    Validator
	history      *market.History

	processedTotal atomic.Uint64

	latencyRecorder LatencyRecorder
}

func New(updates <-chan domain.PriceUpdate, processed chan<- domain.PriceUpdate, store *market.Store, history *market.History, validator Validator, deduplicator *Deduplicator, log *slog.Logger) *Processor {
	return &Processor{
		log:          log,
		updates:      updates,
		processed:    processed,
		store:        store,
		validator:    validator,
		deduplicator: deduplicator,
		history:      history,
	}
}

func (p *Processor) SetLatencyRecorder(recorder LatencyRecorder) {
	p.latencyRecorder = recorder
}

func (p *Processor) ProcessedTotal() uint64 {
	return p.processedTotal.Load()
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

			startedAt := time.Now()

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

			if p.deduplicator.IsDuplicate(update) {
				p.log.Debug(
					"duplicate update",
					slog.String("pair", string(update.Pair)),
					slog.String("exchange", string(update.Exchange)),
					slog.Float64("price", update.Price),
					slog.Time("timestamp", update.Timestamp),
				)
				continue
			}

			p.store.Update(update)
			p.history.Add(update)

			select {
			case <-ctx.Done():
				return
			case p.processed <- update:
				if p.latencyRecorder != nil {
					p.latencyRecorder.Record(time.Since(startedAt))
				}
				p.processedTotal.Add(1)
			}
		}
	}
}
