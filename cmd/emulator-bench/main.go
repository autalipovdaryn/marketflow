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
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	rate := flag.Int("rate", 5000, "messages per second per emulator")
	duration := flag.Duration("duration", 30*time.Second, "benchmark duration")
	flag.Parse()

	if *rate <= 0 {
		log.Error("rate must be greater than zero")
		os.Exit(1)
	}

	if *duration <= 0 {
		log.Error("duration must be greater than zero")
		os.Exit(1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	updates := make(chan domain.PriceUpdate)

	emulator1 := emulator.New(
		"emulator1",
		[]domain.Pair{
			"BTCUSDT",
			"ETHUSDT",
			"SOLUSDT",
		},
		*rate,
	)

	emulator2 := emulator.New(
		"emulator2",
		[]domain.Pair{
			"BTCUSDT",
			"ETHUSDT",
			"SOLUSDT",
		},
		*rate,
	)

	startedAt := time.Now()
	targetRate := *rate * 2
	wg := sync.WaitGroup{}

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

	go func() {

		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		previousGenerated := emulator1.GeneratedTotal() + emulator2.GeneratedTotal()
		previousTime := time.Now()

		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				now := time.Now()

				elapsed := now.Sub(previousTime).Seconds()
				if elapsed <= 0 {
					continue
				}

				generatedNow := emulator1.GeneratedTotal() + emulator2.GeneratedTotal()

				generatedRate :=
					float64(generatedNow-previousGenerated) / elapsed

				log.Info(
					"emulator benchmark",
					"generated_total", generatedNow,
					"target_rate", targetRate,
					"generated_rate", generatedRate,
				)

				previousGenerated = generatedNow
				previousTime = now
			}
		}
	}()

	consumerDone := make(chan struct{})

	go func() {
		defer close(consumerDone)

		for {
			select {
			case <-ctx.Done():
				return
			case <-updates:
			}
		}
	}()

	<-consumerDone

	wg.Wait()

	elapsed := time.Since(startedAt).Seconds()

	generatedTotal := emulator1.GeneratedTotal() + emulator2.GeneratedTotal()

	averageRate := float64(generatedTotal) / elapsed

	achievement := averageRate / float64(targetRate) * 100

	log.Info(
		"emulator benchmark summary",
		"target_rate", targetRate,
		"generated_total", generatedTotal,
		"duration_seconds", elapsed,
		"average_rate", averageRate,
		"achievement_percent", achievement,
	)

}
