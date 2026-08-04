package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/autalipovdaryn/marketflow/internal/app"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	app := app.New(log)

	log.Info("marketflow started")
	app.Run(context.Background())
}
