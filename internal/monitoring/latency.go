package monitoring

import (
	"math"
	"sort"
	"sync"
	"time"
)

type LatencyRecorder struct {
	mu      sync.Mutex
	samples []time.Duration
}

func NewLatencyRecorder() *LatencyRecorder {
	return &LatencyRecorder{}
}

func (r *LatencyRecorder) Record(d time.Duration) {
	r.mu.Lock()
	r.samples = append(r.samples, d)
	r.mu.Unlock()
}

func (r *LatencyRecorder) Percentiles() (p50, p95, p99 time.Duration) {
	r.mu.Lock()

	samples := make([]time.Duration, len(r.samples))
	copy(samples, r.samples)

	r.mu.Unlock()

	sort.Slice(samples, func(i, j int) bool {
		return samples[i] < samples[j]
	})

	p50 = percentile(samples, 0.50)
	p95 = percentile(samples, 0.95)
	p99 = percentile(samples, 0.99)

	return
}

func (r *LatencyRecorder) Count() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return len(r.samples)
}

func percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}

	index := int(math.Ceil(
		p*float64(len(samples)),
	)) - 1

	if index < 0 {
		index = 0
	}

	if index >= len(samples) {
		index = len(samples) - 1
	}

	return samples[index]
}
