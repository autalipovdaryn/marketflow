package emulator

import (
	"context"
	"log/slog"
	"time"
)

func Monitor(ctx context.Context, log *slog.Logger, emulators ...*Emulator) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	previous := make(map[*Emulator]uint64)
	previousTime := time.Now()

	for _, emulator := range emulators {
		previous[emulator] = emulator.GeneratedTotal()
	}

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			now := time.Now()

			elapsed := now.Sub(previousTime).Seconds()
			for _, emulator := range emulators {
				current := emulator.GeneratedTotal()
				prev := previous[emulator]

				rate := float64(current-prev) / elapsed

				log.Info(
					"emulator throughput",
					"exchange", emulator.Name(),
					"configured_rate", emulator.Rate(),
					"generated_total", current,
					"generated_rate", rate,
				)
				previous[emulator] = current
			}
			previousTime = now
		}
	}
}
