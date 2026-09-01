package market

import (
	"sync"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type MarketKey struct {
	Exchange domain.Exchange
	Pair     domain.Pair
}

type History struct {
	mu      sync.RWMutex
	updates map[MarketKey][]domain.PriceUpdate
	window  time.Duration
}

func NewHistory(window time.Duration) *History {
	return &History{
		updates: make(map[MarketKey][]domain.PriceUpdate),
		window:  window,
	}
}

func (h *History) Add(update domain.PriceUpdate) {
	key := MarketKey{Exchange: update.Exchange, Pair: update.Pair}

	cutoff := update.Timestamp.Add(-h.window)

	h.mu.Lock()
	defer h.mu.Unlock()

	res := make([]domain.PriceUpdate, 0, len(h.updates[key]))

	for _, u := range h.updates[key] {
		if u.Timestamp.Before(cutoff) {
			continue
		}
		res = append(res, u)
	}

	res = append(res, update)

	h.updates[key] = res

}

func (h *History) Get(exchange domain.Exchange, pair domain.Pair) []domain.PriceUpdate {

	key := MarketKey{Exchange: exchange, Pair: pair}

	h.mu.RLock()
	defer h.mu.RUnlock()

	result := make([]domain.PriceUpdate, len(h.updates[key]))

	copy(result, h.updates[key])

	return result
}
