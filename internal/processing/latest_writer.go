package processing

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/market"
)

type LatestPriceSink interface {
	SetLatest(ctx context.Context, update domain.PriceUpdate) error
}

type LatestWriter struct {
	log           *slog.Logger
	sink          LatestPriceSink
	retryInterval time.Duration

	pending map[market.MarketKey]domain.PriceUpdate

	ready  []market.MarketKey
	queued map[market.MarketKey]bool

	notify chan struct{}

	mu sync.Mutex
}

func NewLatestWriter(
	sink LatestPriceSink,
	retryInterval time.Duration,
	log *slog.Logger,
) *LatestWriter {
	return &LatestWriter{
		log:           log,
		sink:          sink,
		retryInterval: retryInterval,

		pending: make(map[market.MarketKey]domain.PriceUpdate),

		ready:  make([]market.MarketKey, 0),
		queued: make(map[market.MarketKey]bool),

		notify: make(chan struct{}, 1),
	}
}

func (w *LatestWriter) Publish(update domain.PriceUpdate) {
	key := market.MarketKey{
		Exchange: update.Exchange,
		Pair:     update.Pair,
	}

	w.mu.Lock()

	w.pending[key] = update

	shouldNotify := false

	if !w.queued[key] {
		w.ready = append(w.ready, key)
		w.queued[key] = true
		shouldNotify = true
	}

	w.mu.Unlock()

	if shouldNotify {
		select {
		case w.notify <- struct{}{}:
		default:
		}
	}
}

func (w *LatestWriter) Start(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return

		case <-w.notify:
			for {
				key, update, ok := w.next()
				if !ok {
					break
				}

				if err := w.sink.SetLatest(ctx, update); err != nil {
					w.log.Error(
						"failed to write latest price",
						slog.String("exchange", string(update.Exchange)),
						slog.String("pair", string(update.Pair)),
						slog.Any("error", err),
					)

					w.requeue(key)

					select {
					case <-ctx.Done():
						return
					case <-time.After(w.retryInterval):
						continue
					}
				}

				w.markWritten(key, update)
			}
		}
	}
}

func (w *LatestWriter) next() (market.MarketKey, domain.PriceUpdate, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	for len(w.ready) > 0 {
		key := w.ready[0]

		w.ready[0] = market.MarketKey{}
		w.ready = w.ready[1:]

		w.queued[key] = false

		update, ok := w.pending[key]
		if !ok {
			// Stale ready entry.
			//
			// Redis already contains the current state for this market,
			// so there is nothing left to write.
			continue
		}

		return key, update, true
	}

	return market.MarketKey{}, domain.PriceUpdate{}, false
}

func (w *LatestWriter) markWritten(key market.MarketKey, written domain.PriceUpdate) {
	w.mu.Lock()
	defer w.mu.Unlock()

	current, ok := w.pending[key]
	if !ok {
		return
	}

	// While Redis was writing, a newer value may have arrived.
	// In that case it must remain pending.
	if current != written {
		return
	}

	// Redis already contains the latest known state.
	delete(w.pending, key)
}

func (w *LatestWriter) requeue(key market.MarketKey) {
	w.mu.Lock()
	defer w.mu.Unlock()

	// A Publish() may already have placed this market back
	// into the queue while Redis was performing I/O.
	if w.queued[key] {
		return
	}

	// Nothing is pending anymore — nothing to retry.
	if _, ok := w.pending[key]; !ok {
		return
	}

	w.ready = append(w.ready, key)
	w.queued[key] = true
}
