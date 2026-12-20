package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	application "github.com/autalipovdaryn/marketflow/internal/app"
	"github.com/autalipovdaryn/marketflow/internal/config"
	"github.com/autalipovdaryn/marketflow/internal/exchange/emulator"
	"github.com/autalipovdaryn/marketflow/internal/exchange/simulator"
	"github.com/autalipovdaryn/marketflow/internal/monitoring"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	cfg, err := config.Load()
	if err != nil {
		log.Error("load config", slog.Any("error", err))
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var app *application.Application

	switch cfg.Mode {
	case "emulator":

		emulator1 := emulator.New("emulator1", cfg.Emulator.Pairs, cfg.Emulator.Rate)
		emulator2 := emulator.New("emulator2", cfg.Emulator.Pairs, cfg.Emulator.Rate)

		app = application.New(
			log,
			cfg.DatabaseURL,
			cfg.RedisAddr,
			application.Options{
				GeneratedCounters: []monitoring.GeneratedCounter{
					emulator1,
					emulator2,
				},
			},
			emulator1,
			emulator2,
		)

	case "simulator":
		exchange1 := simulator.New("exchange1", "127.0.0.1:40101", log)
		exchange2 := simulator.New("exchange2", "127.0.0.1:40102", log)

		app = application.New(
			log,
			cfg.DatabaseURL,
			cfg.RedisAddr,
			application.Options{},
			exchange1,
			exchange2,
		)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGTERM, syscall.SIGINT)

	go func() {
		<-quit
		log.Info("received signal to quit")
		cancel()
	}()

	log.Info("marketflow started")
	app.Run(ctx)
	log.Info("application shutdown completed")
}
