package app

import (
	"context"
	"log/slog"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/exchange"
	"github.com/autalipovdaryn/marketflow/internal/exchange/simulator"
	"github.com/autalipovdaryn/marketflow/internal/market"
	"github.com/autalipovdaryn/marketflow/internal/processing"
)

type Application struct {
	log *slog.Logger
}

func New(log *slog.Logger) *Application {
	return &Application{
		log: log,
	}
}

func (app *Application) Run(ctx context.Context) {
	updates := make(chan domain.PriceUpdate)

	store := market.New()

	processor := processing.New(updates, store, app.log)

	manager := exchange.New()

	exchange1 := simulator.New("exchange1", "127.0.0.1:40101", updates, app.log)

	manager.Register(exchange1)

	go manager.Start(ctx)

	processor.Start(ctx)
}
