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
		5000,
		"messages per second per emulator",
	)

	duration := flag.Duration(
		"duration",
		30*time.Second,
		"benchmark duration",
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

	ctx, cancel := context.WithTimeout(
		context.Background(),
		*duration,
	)
	defer cancel()

	updates := make(chan domain.PriceUpdate)
	processed := make(chan domain.PriceUpdate)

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

	latencyRecorder := monitoring.NewLatencyRecorder()

	processor := processing.New(
		updates,
		processed,
		store,
		history,
		*validator,
		deduplicator,
		log,
	)

	processor.SetLatencyRecorder(latencyRecorder)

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

	// Drain processed updates.
	wg.Add(1)
	go func() {
		defer wg.Done()

		for {
			select {
			case <-ctx.Done():
				return

			case <-processed:
			}
		}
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

				generatedRate :=
					float64(
						generatedNow-previousGenerated,
					) / elapsed

				processedRate :=
					float64(
						processedNow-previousProcessed,
					) / elapsed

				log.Info(
					"processor benchmark",
					"target_rate", targetRate,
					"generated_total", generatedNow,
					"processed_total", processedNow,
					"generated_rate", generatedRate,
					"processed_rate", processedRate,
				)

				previousGenerated = generatedNow
				previousProcessed = processedNow
				previousTime = now
			}
		}
	}()

	<-ctx.Done()

	wg.Wait()

	elapsed := time.Since(startedAt).Seconds()

	generatedTotal :=
		emulator1.GeneratedTotal() +
			emulator2.GeneratedTotal()

	processedTotal :=
		processor.ProcessedTotal()

	averageGeneratedRate :=
		float64(generatedTotal) / elapsed

	averageProcessedRate :=
		float64(processedTotal) / elapsed

	generatedAchievement :=
		averageGeneratedRate /
			float64(targetRate) *
			100

	processedAchievement :=
		averageProcessedRate /
			float64(targetRate) *
			100

	p50, p95, p99 := latencyRecorder.Percentiles()

	log.Info(
		"processor benchmark summary",
		"target_rate", targetRate,
		"generated_total", generatedTotal,
		"processed_total", processedTotal,
		"duration_seconds", elapsed,
		"average_generated_rate", averageGeneratedRate,
		"average_processed_rate", averageProcessedRate,
		"generated_achievement_percent", generatedAchievement,
		"processed_achievement_percent", processedAchievement,

		"latency_samples", latencyRecorder.Count(),
		"latency_p50", p50,
		"latency_p95", p95,
		"latency_p99", p99,
	)
}
