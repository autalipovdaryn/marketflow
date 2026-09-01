package market

import (
	"sync"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type Store struct {
	prices map[MarketKey]domain.PriceUpdate
	mu     sync.RWMutex
}

func New() *Store {
	return &Store{
		prices: make(map[MarketKey]domain.PriceUpdate),
	}
}

func (s *Store) Update(update domain.PriceUpdate) {
	key := MarketKey{
		Exchange: update.Exchange,
		Pair:     update.Pair,
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.prices[key] = update
}

func (s *Store) Get(
	exchange domain.Exchange,
	pair domain.Pair,
) (domain.PriceUpdate, bool) {
	key := MarketKey{
		Exchange: exchange,
		Pair:     pair,
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	update, ok := s.prices[key]
	return update, ok
}
