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

	res := make([]domain.PriceUpdate, 0, len(h.updates[key])+1)

	for _, u := range h.updates[key] {
		if u.Timestamp.Before(cutoff) {
			continue
		}

		res = append(res, u)
	}

	res = append(res, update)

	sort.Slice(res, func(i, j int) bool {
		return res[i].Timestamp.Before(res[j].Timestamp)
	})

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
