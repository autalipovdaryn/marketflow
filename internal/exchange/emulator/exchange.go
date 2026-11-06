package emulator

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

const pacingInterval = 10 * time.Millisecond

type Emulator struct {
	name  string
	pairs []domain.Pair
	rate  int

	generated atomic.Uint64
}

func New(name string, pairs []domain.Pair, rate int) *Emulator {
	return &Emulator{
		name:  name,
		pairs: pairs,
		rate:  rate,
	}
}

func (e *Emulator) GeneratedTotal() uint64 {
	return e.generated.Load()
}

func (e *Emulator) Name() string {
	return e.name
}

func (e *Emulator) Rate() int {
	return e.rate
}

func (e *Emulator) Start(
	ctx context.Context,
	updates chan<- domain.PriceUpdate,
) error {
	if e.rate <= 0 {
		return errors.New("emulator rate must be greater than zero")
	}

	if len(e.pairs) == 0 {
		return errors.New("emulator pairs must not be empty")
	}

	ticker := time.NewTicker(pacingInterval)
	defer ticker.Stop()

	// Сколько сообщений в среднем необходимо генерировать
	// за один pacing interval.
	//
	// rate=5000:
	// 5000 * 0.01 = 50 messages/tick
	//
	// rate=50:
	// 50 * 0.01 = 0.5 messages/tick
	messagesPerTick :=
		float64(e.rate) * pacingInterval.Seconds()

	var accumulator float64
	pairIndex := 0

	for {
		select {
		case <-ctx.Done():
			return nil

		case <-ticker.C:
			accumulator += messagesPerTick

			count := int(accumulator)
			accumulator -= float64(count)

			for i := 0; i < count; i++ {
				pair := e.pairs[pairIndex]

				update := domain.PriceUpdate{
					Pair:      pair,
					Exchange:  domain.Exchange(e.name),
					Price:     100_000.0 + rand.Float64()*1_000,
					Timestamp: time.Now(),
				}

				select {
				case <-ctx.Done():
					return nil

				case updates <- update:
					e.generated.Add(1)
				}

				pairIndex++
				if pairIndex == len(e.pairs) {
					pairIndex = 0
				}
			}
		}
	}
}
