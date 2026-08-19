package exchange

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type Manager struct {
	log       *slog.Logger
	exchanges []Exchange
	sleep     func(ctx context.Context, d time.Duration) bool
}

func New(log *slog.Logger) *Manager {
	return &Manager{
		log:       log,
		exchanges: make([]Exchange, 0),
		sleep: func(ctx context.Context, d time.Duration) bool {
			select {
			case <-ctx.Done():
				return false
			case <-time.After(d):
				return true
			}
		},
	}
}

func (m *Manager) runExchange(ctx context.Context, exchange Exchange, updates chan<- domain.PriceUpdate) {
	for {
		err := exchange.Start(ctx, updates)

		if ctx.Err() != nil {
			return
		}

		if err == nil {
			continue
		}
		m.log.Error(
			"exchange start error",
			slog.String("exchange", exchange.Name()),
			slog.Any("error", err),
		)

		if !m.sleep(ctx, 5*time.Second) {
			return
		}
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
			m.runExchange(ctx, exchange, updates)
		}(exchange)
	}
	wg.Wait()
}
