package monitoring

import (
	"context"
	"log/slog"
	"time"
)

type GeneratedCounter interface {
	GeneratedTotal() uint64
}

type ProcessedCounter interface {
	ProcessedTotal() uint64
}

type PersistedCounter interface {
	PersistedTotal() uint64
}

type PipelineMonitor struct {
	log *slog.Logger

	generated []GeneratedCounter
	processed ProcessedCounter
	persisted PersistedCounter
}

func NewPipelineMonitor(
	log *slog.Logger,
	processed ProcessedCounter,
	persisted PersistedCounter,
	generated ...GeneratedCounter,
) *PipelineMonitor {
	return &PipelineMonitor{
		log:       log,
		generated: generated,
		processed: processed,
		persisted: persisted,
	}
}

func (m *PipelineMonitor) Start(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var previousGenerated uint64
	var previousProcessed uint64
	var previousPersisted uint64

	for _, counter := range m.generated {
		previousGenerated += counter.GeneratedTotal()
	}

	previousProcessed = m.processed.ProcessedTotal()
	previousPersisted = m.persisted.PersistedTotal()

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

			var generatedNow uint64
			for _, counter := range m.generated {
				generatedNow += counter.GeneratedTotal()
			}

			processedNow := m.processed.ProcessedTotal()
			persistedNow := m.persisted.PersistedTotal()

			generatedRate :=
				float64(generatedNow-previousGenerated) / elapsed

			processedRate :=
				float64(processedNow-previousProcessed) / elapsed

			persistedRate :=
				float64(persistedNow-previousPersisted) / elapsed

			m.log.Info(
				"pipeline throughput",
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
}
