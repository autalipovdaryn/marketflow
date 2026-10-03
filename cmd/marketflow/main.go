package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/autalipovdaryn/marketflow/internal/app"
	"github.com/autalipovdaryn/marketflow/internal/exchange/simulator"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Error("DATABASE_URL is not set")
		os.Exit(1)
	}

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		log.Error("REDIS_ADDR is not set")
		os.Exit(1)
	}

	exchange1 := simulator.New("exchange1", "127.0.0.1:40101", log)
	exchange2 := simulator.New("exchange2", "127.0.0.1:40102", log)

	app := app.New(log, databaseURL, redisAddr, exchange1, exchange2)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGTERM, syscall.SIGINT)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		<-quit
		log.Info("received signal to quit")
		cancel()
	}()

	log.Info("marketflow started")
	app.Run(ctx)
}
