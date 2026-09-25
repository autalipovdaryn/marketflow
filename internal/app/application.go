package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/exchange"
	"github.com/autalipovdaryn/marketflow/internal/http"
	"github.com/autalipovdaryn/marketflow/internal/market"
	"github.com/autalipovdaryn/marketflow/internal/processing"
	"github.com/autalipovdaryn/marketflow/internal/storage/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Application struct {
	log         *slog.Logger
	exchanges   []exchange.Exchange
	databaseURL string
}

func New(log *slog.Logger, databaseURL string, exchanges ...exchange.Exchange) *Application {
	return &Application{
		exchanges:   exchanges,
		log:         log,
		databaseURL: databaseURL,
	}
}

func (app *Application) Run(parentCtx context.Context) {
	updates := make(chan domain.PriceUpdate)
	persist := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	pool, err := pgxpool.New(ctx, app.databaseURL)
	if err != nil {
		app.log.Error("DB connection error", slog.Any("error", err))
		return
	}
	defer pool.Close()

	pingCtx, pingCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer pingCancel()
	if err = pool.Ping(pingCtx); err != nil {
		app.log.Error("DB connection error", slog.Any("error", err))
		return
	}

	repo := postgres.New(pool)

	batchWriter, err := processing.NewBatchWriter(repo, 100, 10*time.Second)
	if err != nil {
		app.log.Error("Batch Writer init error", slog.Any("error", err))
		return
	}
	batchWriterFailed := false

	store := market.New()

	history := market.NewHistory(time.Minute)

	validator := processing.NewValidator(time.Second * 5)

	deduplicator := processing.NewDeduplicator()

	processor := processing.New(updates, persist, store, history, *validator, deduplicator, app.log)

	manager := exchange.New(app.log)
	for _, exchange := range app.exchanges {
		manager.Register(exchange)
	}

	handler := http.New(store, app.log)

	server := http.NewServer(handler, ":8080")

	managerCtx, stopManager := context.WithCancel(ctx)
	managerDone := make(chan struct{})
	defer stopManager()

	go func() {
		defer close(managerDone)

		app.log.Info("manager start")
		manager.Start(managerCtx, updates)
	}()

	batchWriterCtx, stopBatchWriter := context.WithCancel(context.Background())
	defer stopBatchWriter()
	batchWriterDone := make(chan struct{})
	batchWriterErr := make(chan error, 1)

	go func() {
		defer close(batchWriterDone)

		app.log.Info("batch writer start")
		batchWriterErr <- batchWriter.Start(batchWriterCtx, persist)
	}()

	serverErr := make(chan error, 1)

	go func() {

		app.log.Info("start http server", slog.String("addr", ":8080"))
		serverErr <- server.Start()
	}()

	processorCtx, stopProcessor := context.WithCancel(context.Background())
	defer stopProcessor()
	processorDone := make(chan struct{})

	go func() {
		defer close(processorDone)

		app.log.Info("processor start")
		processor.Start(processorCtx)
	}()

	select {
	case <-ctx.Done():
		app.log.Info("shutdown requested")
	case err := <-serverErr:
		if err != nil {
			app.log.Error("server error", slog.Any("error", err))
			cancel()
		}
	case err := <-batchWriterErr:
		if err != nil {
			app.log.Error(
				"batch writer error",
				slog.Any("error", err),
			)
			batchWriterFailed = true
		} else {
			app.log.Warn("batch writer stopped unexpectedly")
			batchWriterFailed = true
		}

	}
	if err := server.Shutdown(); err != nil {
		app.log.Error("shutdown error", slog.Any("error", err))
	}

	stopManager()

	if batchWriterFailed {
		stopProcessor()
	}

	<-managerDone

	close(updates)

	<-processorDone

	close(persist)

	<-batchWriterDone
}
