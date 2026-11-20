package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/exchange/emulator"
	"github.com/autalipovdaryn/marketflow/internal/market"
	"github.com/autalipovdaryn/marketflow/internal/monitoring"
	"github.com/autalipovdaryn/marketflow/internal/processing"
	"github.com/autalipovdaryn/marketflow/internal/storage/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
)

type LoadProfile struct {
	Name     string
	Rate     int
	Duration time.Duration
}

type ScenarioResult struct {
	Name       string
	TargetRate int

	Generated uint64
	Processed uint64
	Persisted uint64

	GeneratedRate float64
	ProcessedRate float64
	PersistedRate float64

	Achievement float64

	ProcessorP50 time.Duration
	ProcessorP95 time.Duration
	ProcessorP99 time.Duration

	PersistenceP50 time.Duration
	PersistenceP95 time.Duration
	PersistenceP99 time.Duration
}

func main() {
	log := slog.New(
		slog.NewJSONHandler(
			os.Stdout,
			&slog.HandlerOptions{
				Level: slog.LevelDebug,
			},
		),
	)

	databaseURL := flag.String(
		"database-url",
		os.Getenv("DATABASE_URL"),
		"PostgreSQL connection URL",
	)

	batchSize := flag.Int(
		"batch-size",
		500,
		"postgres batch size",
	)

	flag.Parse()

	if *databaseURL == "" {
		log.Error("database URL is required")
		os.Exit(1)
	}

	if *batchSize <= 0 {
		log.Error("batch size must be greater than zero")
		os.Exit(1)
	}

	profiles := []LoadProfile{
		{
			Name:     "baseline",
			Rate:     10_000,
			Duration: 30 * time.Second,
		},
		{
			Name:     "high",
			Rate:     25_000,
			Duration: 30 * time.Second,
		},
		{
			Name:     "near-saturation",
			Rate:     35_000,
			Duration: 30 * time.Second,
		},
	}

	pool, err := pgxpool.New(
		context.Background(),
		*databaseURL,
	)
	if err != nil {
		log.Error("create postgres pool", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	pingCtx, pingCancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer pingCancel()

	if err := pool.Ping(pingCtx); err != nil {
		log.Error(
			"ping postgres",
			"error", err,
		)
		os.Exit(1)
	}

	results := make([]ScenarioResult, 0, len(profiles))

	for _, profile := range profiles {
		log.Info(
			"load profile started",
			"profile", profile.Name,
			"target_rate", profile.Rate*2,
		)

		if _, err := pool.Exec(context.Background(), "TRUNCATE TABLE price_updates RESTART IDENTITY;"); err != nil {
			log.Error("truncate database error", slog.Any("error", err))
			os.Exit(1)
		}

		result, err := runProfile(
			context.Background(),
			profile,
			pool,
			*batchSize,
			log,
		)
		if err != nil {
			log.Error(
				"run profile",
				"profile", profile.Name,
				"error", err,
			)
			os.Exit(1)
		}

		results = append(results, result)

		log.Info(
			"load profile result",
			"profile", result.Name,
			"target_rate", result.TargetRate,
			"generated_total", result.Generated,
			"processed_total", result.Processed,
			"persisted_total", result.Persisted,
			"generated_rate", result.GeneratedRate,
			"processed_rate", result.ProcessedRate,
			"persisted_rate", result.PersistedRate,
			"achievement_percent", result.Achievement,
			"processor_p50", result.ProcessorP50,
			"processor_p95", result.ProcessorP95,
			"processor_p99", result.ProcessorP99,
			"persistence_p50", result.PersistenceP50,
			"persistence_p95", result.PersistenceP95,
			"persistence_p99", result.PersistenceP99,
		)
	}

	log.Info("load scenario completed")

	for _, result := range results {
		log.Info(
			"load scenario summary",
			"profile", result.Name,
			"target_rate", result.TargetRate,
			"persisted_rate", result.PersistedRate,
			"achievement_percent", result.Achievement,
			"processor_p99", result.ProcessorP99,
			"persistence_p99", result.PersistenceP99,
		)
	}
}

func runProfile(
	parent context.Context,
	profile LoadProfile,
	pool *pgxpool.Pool,
	batchSize int,
	log *slog.Logger,
) (ScenarioResult, error) {
	if profile.Rate <= 0 {
		return ScenarioResult{}, errors.New("profile rate must be greater than zero")
	}

	if profile.Duration <= 0 {
		return ScenarioResult{}, errors.New("profile duration must be greater than zero")
	}

	ctx, cancel := context.WithTimeout(
		parent,
		profile.Duration,
	)
	defer cancel()

	targetRate := profile.Rate * 2

	updates := make(chan domain.PriceUpdate)
	processed := make(chan domain.PriceUpdate)
	postgresCh := make(chan domain.PriceUpdate)

	pairs := []domain.Pair{
		"BTCUSDT",
		"ETHUSDT",
		"SOLUSDT",
	}

	emulator1 := emulator.New(
		"emulator1",
		pairs,
		profile.Rate,
	)

	emulator2 := emulator.New(
		"emulator2",
		pairs,
		profile.Rate,
	)

	store := market.New()
	history := market.NewHistory(time.Minute)

	validator := processing.NewValidator(
		5 * time.Second,
	)

	deduplicator := processing.NewDeduplicator()

	processor := processing.New(
		updates,
		processed,
		store,
		history,
		*validator,
		deduplicator,
		log,
	)

	postgresRepo := postgres.New(pool)

	processorLatency := monitoring.NewLatencyRecorder()
	persistenceLatency := monitoring.NewLatencyRecorder()

	batchWriter, err := processing.NewBatchWriter(
		postgresRepo,
		batchSize,
		10*time.Second,
	)
	if err != nil {
		return ScenarioResult{}, err
	}

	processor.SetLatencyRecorder(processorLatency)
	batchWriter.SetLatencyRecorder(persistenceLatency)

	startedAt := time.Now()

	var wg sync.WaitGroup

	// Emulator 1.
	wg.Add(1)
	go func() {
		defer wg.Done()

		if err := emulator1.Start(ctx, updates); err != nil {
			log.Error(
				"emulator error",
				"exchange", emulator1.Name(),
				"error", err,
			)
		}
	}()

	// Emulator 2.
	wg.Add(1)
	go func() {
		defer wg.Done()

		if err := emulator2.Start(ctx, updates); err != nil {
			log.Error(
				"emulator error",
				"exchange", emulator2.Name(),
				"error", err,
			)
		}
	}()

	// Processor.
	wg.Add(1)
	go func() {
		defer wg.Done()

		processor.Start(ctx)
	}()

	// Direct forwarding:
	// Processor -> PostgreSQL BatchWriter.
	wg.Add(1)
	go func() {
		defer wg.Done()

		for {
			select {
			case <-ctx.Done():
				return

			case update, ok := <-processed:
				if !ok {
					return
				}

				select {
				case <-ctx.Done():
					return
				case postgresCh <- update:
				}
			}
		}
	}()

	// BatchWriter.
	batchWriterErr := make(chan error, 1)

	wg.Add(1)
	go func() {
		defer wg.Done()

		batchWriterErr <- batchWriter.Start(
			ctx,
			postgresCh,
		)
	}()

	<-ctx.Done()

	wg.Wait()

	batchErr := <-batchWriterErr

	if batchErr != nil &&
		!errors.Is(batchErr, context.Canceled) &&
		!errors.Is(batchErr, context.DeadlineExceeded) {

		return ScenarioResult{}, batchErr
	}

	generatedTotal := emulator1.GeneratedTotal() +
		emulator2.GeneratedTotal()

	processedTotal := processor.ProcessedTotal()
	persistedTotal := batchWriter.PersistedTotal()

	elapsed := time.Since(startedAt).Seconds()

	generatedRate := float64(generatedTotal) / elapsed

	processedRate := float64(processedTotal) / elapsed

	persistedRate := float64(persistedTotal) / elapsed

	achievement := persistedRate /
		float64(targetRate) *
		100

	processorP50, processorP95, processorP99 := processorLatency.Percentiles()

	persistenceP50, persistenceP95, persistenceP99 := persistenceLatency.Percentiles()

	return ScenarioResult{
		Name:       profile.Name,
		TargetRate: targetRate,

		Generated: generatedTotal,
		Processed: processedTotal,
		Persisted: persistedTotal,

		GeneratedRate: generatedRate,
		ProcessedRate: processedRate,
		PersistedRate: persistedRate,

		Achievement: achievement,

		ProcessorP50: processorP50,
		ProcessorP95: processorP95,
		ProcessorP99: processorP99,

		PersistenceP50: persistenceP50,
		PersistenceP95: persistenceP95,
		PersistenceP99: persistenceP99,
	}, nil
}
