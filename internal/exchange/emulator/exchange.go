package emulator

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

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

func (e *Emulator) Start(ctx context.Context, updates chan<- domain.PriceUpdate) error {
	if e.rate <= 0 {
		return errors.New("emulator rate must be greater than zero")
	}

	if len(e.pairs) == 0 {
		return errors.New("emulator pairs must not be empty")
	}

	interval := time.Second / time.Duration(e.rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	i := 0

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:

			pair := e.pairs[i]
			price := 100_000.0 + rand.Float64()*1_000
			timestamp := time.Now()

			update := domain.PriceUpdate{
				Pair:      pair,
				Exchange:  domain.Exchange(e.name),
				Price:     price,
				Timestamp: timestamp,
			}
			select {
			case <-ctx.Done():
				return nil
			case updates <- update:
				e.generated.Add(1)
			}

			i++
			if i == len(e.pairs) {
				i = 0
			}
		}
	}
}
