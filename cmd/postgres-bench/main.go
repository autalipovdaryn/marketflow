package main

import (
	"context"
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

func main() {
	log := slog.New(
		slog.NewJSONHandler(
			os.Stdout,
			&slog.HandlerOptions{
				Level: slog.LevelDebug,
			},
		),
	)

	rate := flag.Int(
		"rate",
		25000,
		"messages per second per emulator",
	)

	duration := flag.Duration(
		"duration",
		30*time.Second,
		"benchmark duration",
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

	if *rate <= 0 {
		log.Error("rate must be greater than zero")
		os.Exit(1)
	}

	if *duration <= 0 {
		log.Error("duration must be greater than zero")
		os.Exit(1)
	}

	if *databaseURL == "" {
		log.Error("database URL is required")
		os.Exit(1)
	}

	if *batchSize <= 0 {
		log.Error("batch size must be greater than zero")
		os.Exit(1)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		*duration,
	)
	defer cancel()

	pool, err := pgxpool.New(ctx, *databaseURL)
	if err != nil {
		log.Error(
			"create postgres pool",
			"error", err,
		)
		os.Exit(1)
	}
	defer pool.Close()

	pingCtx, pingCancel := context.WithTimeout(
		ctx,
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
		*rate,
	)

	emulator2 := emulator.New(
		"emulator2",
		pairs,
		*rate,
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

	latencyRecorder := monitoring.NewLatencyRecorder()

	batchWriter, err := processing.NewBatchWriter(
		postgresRepo,
		*batchSize,
		10*time.Second,
	)
	if err != nil {
		log.Error(
			"create batch writer",
			"error", err,
		)
		os.Exit(1)
	}

	batchWriter.SetLatencyRecorder(latencyRecorder)

	targetRate := *rate * 2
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

			case update := <-processed:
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

	// Throughput monitor.
	wg.Add(1)
	go func() {
		defer wg.Done()

		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		previousGenerated :=
			emulator1.GeneratedTotal() +
				emulator2.GeneratedTotal()

		previousProcessed :=
			processor.ProcessedTotal()

		previousPersisted :=
			batchWriter.PersistedTotal()

		previousTime := time.Now()

		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				now := time.Now()

				elapsed :=
					now.Sub(previousTime).Seconds()

				if elapsed <= 0 {
					continue
				}

				generatedNow :=
					emulator1.GeneratedTotal() +
						emulator2.GeneratedTotal()

				processedNow :=
					processor.ProcessedTotal()

				persistedNow :=
					batchWriter.PersistedTotal()

				generatedRate :=
					float64(
						generatedNow-previousGenerated,
					) / elapsed

				processedRate :=
					float64(
						processedNow-previousProcessed,
					) / elapsed

				persistedRate :=
					float64(
						persistedNow-previousPersisted,
					) / elapsed

				log.Info(
					"postgres benchmark",
					"target_rate", targetRate,
					"generated_total", generatedNow,
					"processed_total", processedNow,
					"persisted_total", persistedNow,
					"generated_rate", generatedRate,
					"processed_rate", processedRate,
					"persisted_rate", persistedRate,
				)

				previousGenerated = generatedNow
				previousProcessed = processedNow
				previousPersisted = persistedNow
				previousTime = now
			}
		}
	}()

	<-ctx.Done()

	wg.Wait()

	select {
	case err := <-batchWriterErr:
		if err != nil && err != context.Canceled {
			log.Error(
				"batch writer error",
				"error", err,
			)
		}
	default:
	}

	elapsed := time.Since(startedAt).Seconds()

	generatedTotal :=
		emulator1.GeneratedTotal() +
			emulator2.GeneratedTotal()

	processedTotal :=
		processor.ProcessedTotal()

	persistedTotal :=
		batchWriter.PersistedTotal()

	averageGeneratedRate :=
		float64(generatedTotal) / elapsed

	averageProcessedRate :=
		float64(processedTotal) / elapsed

	averagePersistedRate :=
		float64(persistedTotal) / elapsed

	generatedAchievement :=
		averageGeneratedRate /
			float64(targetRate) *
			100

	processedAchievement :=
		averageProcessedRate /
			float64(targetRate) *
			100

	persistedAchievement :=
		averagePersistedRate /
			float64(targetRate) *
			100

	p50, p95, p99 := latencyRecorder.Percentiles()

	log.Info(
		"postgres benchmark summary",
		"target_rate", targetRate,
		"generated_total", generatedTotal,
		"processed_total", processedTotal,
		"persisted_total", persistedTotal,
		"duration_seconds", elapsed,
		"average_generated_rate", averageGeneratedRate,
		"average_processed_rate", averageProcessedRate,
		"average_persisted_rate", averagePersistedRate,
		"generated_achievement_percent", generatedAchievement,
		"processed_achievement_percent", processedAchievement,
		"persisted_achievement_percent", persistedAchievement,
		"latency_samples", latencyRecorder.Count(),
		"persistence_latency_p50", p50,
		"persistence_latency_p95", p95,
		"persistence_latency_p99", p99,
	)
}
