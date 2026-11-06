package market

import (
	"sort"
	"sync"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type MarketKey struct {
	Exchange domain.Exchange
	Pair     domain.Pair
}

type History struct {
	mu              sync.RWMutex
	updates         map[MarketKey][]domain.PriceUpdate
	latestTimestamp map[MarketKey]time.Time
	window          time.Duration
}

func NewHistory(window time.Duration) *History {
	return &History{
		updates:         make(map[MarketKey][]domain.PriceUpdate),
		latestTimestamp: make(map[MarketKey]time.Time),
		window:          window,
	}
}
func (h *History) Add(update domain.PriceUpdate) {
	key := MarketKey{
		Exchange: update.Exchange,
		Pair:     update.Pair,
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if update.Timestamp.After(h.latestTimestamp[key]) {
		h.latestTimestamp[key] = update.Timestamp
	}

	cutoff := h.latestTimestamp[key].Add(-h.window)

	if update.Timestamp.Before(cutoff) {
		return
	}

	updates := h.updates[key]

	// History is always sorted by timestamp.
	//
	// Find the first update that still belongs to the window.
	firstValid := sort.Search(len(updates), func(i int) bool {
		return !updates[i].Timestamp.Before(cutoff)
	})

	if firstValid > 0 {
		updates = updates[firstValid:]
	}

	// Fast path:
	// normal market-data updates usually arrive in timestamp order.
	if len(updates) == 0 ||
		!update.Timestamp.Before(updates[len(updates)-1].Timestamp) {

		h.updates[key] = append(updates, update)
		return
	}

	// Slow path:
	// handle an out-of-order event while keeping history sorted.
	insertAt := sort.Search(len(updates), func(i int) bool {
		return !updates[i].Timestamp.Before(update.Timestamp)
	})

	updates = append(updates, domain.PriceUpdate{})

	copy(
		updates[insertAt+1:],
		updates[insertAt:],
	)

	updates[insertAt] = update

	h.updates[key] = updates
}

func (h *History) Get(exchange domain.Exchange, pair domain.Pair) []domain.PriceUpdate {
	key := MarketKey{Exchange: exchange, Pair: pair}

	h.mu.RLock()
	defer h.mu.RUnlock()

	result := make([]domain.PriceUpdate, len(h.updates[key]))

	copy(result, h.updates[key])

	return result
}
