package processing

import (
	"sync"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type Deduplicator struct {
	mu     sync.Mutex
	prices map[dedupKey]float64
}

func NewDeduplicator() *Deduplicator {
	return &Deduplicator{
		prices: make(map[dedupKey]float64),
	}
}

type dedupKey struct {
	Pair     domain.Pair
	Exchange domain.Exchange
}

func (d *Deduplicator) IsDuplicate(update domain.PriceUpdate) bool {
	key := dedupKey{
		Pair:     update.Pair,
		Exchange: update.Exchange,
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	price := d.prices[key]
	if price != update.Price {
		d.prices[key] = update.Price
		return false
	}

	return true
}
