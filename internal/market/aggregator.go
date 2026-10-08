package market

import (
	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type PriceStats struct {
	Exchange domain.Exchange `json:"exchange"`
	Pair     domain.Pair     `json:"pair"`

	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
	Avg   float64 `json:"avg"`
	Count int     `json:"count"`
}
type Aggregator struct {
	history *History
}

func NewAggregator(history *History) *Aggregator {
	return &Aggregator{
		history: history,
	}
}

func (a *Aggregator) Stats(exchange domain.Exchange, pair domain.Pair) (PriceStats, bool) {
	updates := a.history.Get(exchange, pair)

	if len(updates) == 0 {
		return PriceStats{}, false
	}

	minPrice := updates[0].Price
	maxPrice := updates[0].Price
	sum := 0.0

	for _, update := range updates {
		if update.Price < minPrice {
			minPrice = update.Price
		}

		if update.Price > maxPrice {
			maxPrice = update.Price
		}

		sum += update.Price
	}

	return PriceStats{
		Exchange: exchange,
		Pair:     pair,
		Min:      minPrice,
		Max:      maxPrice,
		Avg:      sum / float64(len(updates)),
		Count:    len(updates),
	}, true
}
