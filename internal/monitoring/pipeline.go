package monitoring

type GeneratedCounter interface {
	GeneratedTotal() uint64
}

type ProcessedCounter interface {
	ProcessedTotal() uint64
}

type PersistedCounter interface {
	PersistedTotal() uint64
}

type Monitor struct {
	generatedCounter GeneratedCounter
	processedCounter ProcessedCounter
	persistedCounter PersistedCounter
}

func New(generatedCounter GeneratedCounter, processedCounter ProcessedCounter, persistedCounter PersistedCounter) *Monitor {
	return &Monitor{
		generatedCounter: generatedCounter,
		processedCounter: processedCounter,
		persistedCounter: persistedCounter,
	}
}
