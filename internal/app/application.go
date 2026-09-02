package app

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/exchange"
	"github.com/autalipovdaryn/marketflow/internal/http"
	"github.com/autalipovdaryn/marketflow/internal/market"
	"github.com/autalipovdaryn/marketflow/internal/processing"
)

type Application struct {
	log       *slog.Logger
	exchanges []exchange.Exchange

	wg sync.WaitGroup
}

func New(log *slog.Logger, exchanges ...exchange.Exchange) *Application {
	return &Application{
		exchanges: exchanges,
		log:       log,
	}
}

func (app *Application) Run(parentCtx context.Context) {
	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	store := market.New()

	history := market.NewHistory(time.Minute)

	validator := processing.NewValidator(time.Second * 5)

	deduplicator := processing.NewDeduplicator()

	processor := processing.New(updates, store, history, *validator, deduplicator, app.log)

	manager := exchange.New(app.log)
	for _, exchange := range app.exchanges {
		manager.Register(exchange)
	}

	handler := http.New(store, app.log)

	server := http.NewServer(handler, ":8080")

	app.wg.Add(1)
	go func() {
		defer app.wg.Done()
		app.log.Info("manager start")
		manager.Start(ctx, updates)
	}()

	serverErr := make(chan error, 1)
	app.wg.Add(1)
	go func() {
		defer app.wg.Done()
		app.log.Info("start http server", slog.String("addr", ":8080"))
		serverErr <- server.Start()
	}()

	app.wg.Add(1)
	go func() {
		defer app.wg.Done()
		app.log.Info("processor start")
		processor.Start(ctx)
	}()

	select {
	case <-ctx.Done():
		app.log.Info("shutdown requested")
	case err := <-serverErr:
		if err != nil {
			app.log.Error("server error", slog.Any("error", err))
			cancel()
		}
	}
	if err := server.Shutdown(); err != nil {
		app.log.Error("shutdown error", slog.Any("error", err))
	}
	app.wg.Wait()
}
