package exchange

import (
	"context"
	"sync"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type Manager struct {
	exchanges []Exchange
	errCh     chan ExchangeError
}

type ExchangeError struct {
	ExchangeName string
	Err          error
}

func New() *Manager {
	return &Manager{
		exchanges: make([]Exchange, 0),
		errCh:     make(chan ExchangeError),
	}
}

func (m *Manager) Register(exchange Exchange) {
	m.exchanges = append(m.exchanges, exchange)
}

func (m *Manager) Start(ctx context.Context, updates chan<- domain.PriceUpdate) {
	wg := sync.WaitGroup{}
	for _, exchange := range m.exchanges {
		wg.Add(1)
		go func(exchange Exchange) {
			defer wg.Done()
			err := exchange.Start(ctx, updates)
			if err != nil {
				exgErr := ExchangeError{
					ExchangeName: exchange.Name(),
					Err:          err,
				}
				select {
				case m.errCh <- exgErr:
				case <-ctx.Done():
					return
				}
			}
		}(exchange)
	}
	wg.Wait()
}

func (m *Manager) Errors() <-chan ExchangeError {
	return m.errCh
}
