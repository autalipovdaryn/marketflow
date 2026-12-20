package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/exchange"
	"github.com/autalipovdaryn/marketflow/internal/http"
	"github.com/autalipovdaryn/marketflow/internal/market"
	"github.com/autalipovdaryn/marketflow/internal/monitoring"
	"github.com/autalipovdaryn/marketflow/internal/processing"
	"github.com/autalipovdaryn/marketflow/internal/storage/postgres"
	redisstorage "github.com/autalipovdaryn/marketflow/internal/storage/redis"
	"github.com/autalipovdaryn/marketflow/internal/websocket"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type Application struct {
	log       *slog.Logger
	exchanges []exchange.Exchange

	opts Options

	databaseURL string
	redisAddr   string
}

type Options struct {
	GeneratedCounters []monitoring.GeneratedCounter
}

func New(log *slog.Logger, databaseURL string, redisAddr string, opts Options, exchanges ...exchange.Exchange) *Application {
	return &Application{
		exchanges: exchanges,
		opts:      opts,

		log:         log,
		databaseURL: databaseURL,
		redisAddr:   redisAddr,
	}
}

const (
	batchSize                = 500
	flushInterval            = 10 * time.Second
	websocketShutdownTimeout = 5 * time.Second
)

func (app *Application) shutdownWebSocketHub(hub *websocket.Hub) {
	wsHubShutdownCtx, wsHubShutdownCancel := context.WithTimeout(context.Background(), websocketShutdownTimeout)
	defer wsHubShutdownCancel()

	app.log.Info("shutting down websocket hub", slog.Int("active_clients", hub.Count()))

	shutdownErr := hub.Shutdown(wsHubShutdownCtx)

	if shutdownErr != nil {
		app.log.Error(
			"websocket hub shutdown failed",
			slog.Any("error", shutdownErr),
			slog.Int("remaining_clients", hub.Count()),
		)
	} else {
		app.log.Info("websocket hub shutdown completed")
	}
}

func (app *Application) connectDB(ctx context.Context) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, app.databaseURL)
	if err != nil {
		return nil, err
	}

	pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
	defer pingCancel()
	if err = pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, err
	}

	return pool, nil
}

func (app *Application) connectRedis(ctx context.Context) (*redis.Client, error) {
	client := redis.NewClient(&redis.Options{
		Addr: app.redisAddr,
	})

	pingCtx, pingCancel := context.WithTimeout(ctx, 2*time.Second)
	defer pingCancel()

	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		return nil, err
	}

	return client, nil
}

func (app *Application) Run(parentCtx context.Context) {
	updates := make(chan domain.PriceUpdate)
	processed := make(chan domain.PriceUpdate)
	postgresCh := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	pool, err := app.connectDB(ctx)
	if err != nil {
		app.log.Error("DB connection error", slog.Any("error", err))
		return
	}
	defer pool.Close()

	redisClient, err := app.connectRedis(ctx)
	if err != nil {
		app.log.Error("redis connection error", slog.Any("error", err))
		return
	}
	defer redisClient.Close()

	postgresRepo := postgres.New(pool)
	redisRepo := redisstorage.New(redisClient)

	batchWriter, err := processing.NewBatchWriter(postgresRepo, batchSize, flushInterval)
	if err != nil {
		app.log.Error("Batch Writer init error", slog.Any("error", err))
		return
	}
	batchWriterFailed := false

	latestWriter := processing.NewLatestWriter(redisRepo, time.Second, app.log)

	store := market.New()
	history := market.NewHistory(time.Minute)

	aggregator := market.NewAggregator(history)
	validator := processing.NewValidator(time.Second * 5)
	deduplicator := processing.NewDeduplicator()

	processor := processing.New(updates, processed, store, history, *validator, deduplicator, app.log)

	fanout := processing.NewFanOut(postgresCh, latestWriter)

	manager := exchange.New(app.log)
	for _, exchange := range app.exchanges {
		manager.Register(exchange)
	}

	wsHub := websocket.NewHub()
	wsHandler := websocket.NewHandler(wsHub, app.log)

	handler := http.New(store, aggregator, postgresRepo, app.log)
	server := http.NewServer(wsHandler, handler, ":8080")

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
		batchWriterErr <- batchWriter.Start(batchWriterCtx, postgresCh)
	}()

	latestWriterCtx, stopLatestWriter := context.WithCancel(context.Background())
	defer stopLatestWriter()
	latestWriterDone := make(chan struct{})
	go func() {
		defer close(latestWriterDone)
		latestWriter.Start(latestWriterCtx)
	}()

	serverErr := make(chan error, 1)
	go func() {
		app.log.Info("start http server", slog.String("addr", ":8080"))
		serverErr <- server.Start()
	}()

	fanoutCtx, stopFanout := context.WithCancel(context.Background())
	defer stopFanout()
	fanoutDone := make(chan struct{})
	go func() {
		defer close(fanoutDone)
		app.log.Info("fanout start")
		fanout.Start(fanoutCtx, processed)
	}()

	processorCtx, stopProcessor := context.WithCancel(context.Background())
	defer stopProcessor()
	processorDone := make(chan struct{})
	go func() {
		defer close(processorDone)

		app.log.Info("processor start")
		processor.Start(processorCtx)
	}()

	if len(app.opts.GeneratedCounters) > 0 {
		monitor := monitoring.NewPipelineMonitor(
			app.log,
			processor,
			batchWriter,
			app.opts.GeneratedCounters...,
		)

		go monitor.Start(ctx)
	}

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

	app.log.Info("shutting down HTTP server")
	if err := server.Shutdown(); err != nil {
		app.log.Error("shutdown error", slog.Any("error", err))
	}

	app.shutdownWebSocketHub(wsHub)

	app.log.Info("stopping exchange manager")
	stopManager()

	if batchWriterFailed {
		stopProcessor()
		stopFanout()
	}

	<-managerDone
	close(updates)

	<-processorDone
	close(processed)

	<-fanoutDone
	close(postgresCh)

	<-batchWriterDone

	stopLatestWriter()
	<-latestWriterDone
}
