package app

import (
	"context"
	"log/slog"
	"sync"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/exchange"
	"github.com/autalipovdaryn/marketflow/internal/exchange/simulator"
	"github.com/autalipovdaryn/marketflow/internal/http"
	"github.com/autalipovdaryn/marketflow/internal/market"
	"github.com/autalipovdaryn/marketflow/internal/processing"
)

type Application struct {
	log *slog.Logger
	wg  sync.WaitGroup
}

func New(log *slog.Logger) *Application {
	return &Application{
		log: log,
	}
}

func (app *Application) Run(parentCtx context.Context) {

	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	updates := make(chan domain.PriceUpdate)

	store := market.New()

	processor := processing.New(updates, store, app.log)

	manager := exchange.New()

	exchange1 := simulator.New("exchange1", "127.0.0.1:40101", updates, app.log)

	manager.Register("exchange1", exchange1)
	// exgErrCh := manager.Errors()

	handler := http.New(store, app.log)

	server := http.NewServer(handler, ":8080")

	app.wg.Add(1)
	go func() {
		defer app.wg.Done()
		app.log.Info("manager start")
		manager.Start(ctx)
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
	case exgErr := <-manager.Errors():
		app.log.Error("exchange manager error", slog.String("exchange", exgErr.ExchangeName), slog.Any("error", exgErr.Err))
		cancel()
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
