package market

import (
	"sync"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type Store struct {
	prices map[domain.Pair]domain.PriceUpdate
	mu     sync.RWMutex
}

func New() *Store {
	return &Store{
		prices: map[domain.Pair]domain.PriceUpdate{},
	}
}

func (s *Store) Update(update domain.PriceUpdate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prices[update.Pair] = update

}

func (s *Store) Get(pair domain.Pair) (domain.PriceUpdate, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	update, ok := s.prices[pair]
	return update, ok
}
