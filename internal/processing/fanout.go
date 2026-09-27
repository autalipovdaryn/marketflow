package processing

import (
	"context"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type FanOut struct {
	postgres chan<- domain.PriceUpdate
}

func NewFanOut(postgres chan<- domain.PriceUpdate) *FanOut {
	return &FanOut{
		postgres: postgres,
	}
}

func (f *FanOut) Start(ctx context.Context, updates <-chan domain.PriceUpdate) {
	for {
		select {
		case <-ctx.Done():
			return
		case update, ok := <-updates:
			if !ok {
				return
			}
			select {
			case <-ctx.Done():
				return
			case f.postgres <- update:
			}
		}
	}
}
