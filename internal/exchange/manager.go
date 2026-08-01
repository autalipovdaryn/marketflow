package exchange

import "context"

type Manager struct {
	exchanges []Exchange
}

func New() *Manager {
	return &Manager{
		exchanges: make([]Exchange, 0),
	}
}

func (m *Manager) Register(exchange Exchange) {
	m.exchanges = append(m.exchanges, exchange)
}

func (m *Manager) Start(ctx context.Context) {
	for _, exchange := range m.exchanges {
		go exchange.Start(ctx)
	}
}
