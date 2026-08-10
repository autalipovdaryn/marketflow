package exchange

import (
	"context"
	"sync"
)

type Manager struct {
	registered []registeredExchange
	errCh      chan ExchangeError
}

type registeredExchange struct {
	name     string
	exchange Exchange
}

type ExchangeError struct {
	ExchangeName string
	Err          error
}

func New() *Manager {
	return &Manager{
		registered: make([]registeredExchange, 0),
		errCh:      make(chan ExchangeError),
	}
}

func (m *Manager) Register(name string, exchange Exchange) {
	registered := registeredExchange{
		name:     name,
		exchange: exchange,
	}
	m.registered = append(m.registered, registered)
}

func (m *Manager) Start(ctx context.Context) {
	wg := sync.WaitGroup{}
	for _, registered := range m.registered {
		wg.Add(1)
		go func(registered registeredExchange) {
			defer wg.Done()
			err := registered.exchange.Start(ctx)
			if err != nil {
				exgErr := ExchangeError{
					ExchangeName: registered.name,
					Err:          err,
				}
				select {
				case m.errCh <- exgErr:
				case <-ctx.Done():
					return
				}
			}

		}(registered)
	}
	wg.Wait()
}

func (m *Manager) Errors() <-chan ExchangeError {
	return m.errCh
}
