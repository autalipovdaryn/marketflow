package processing

import (
	"context"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type LatestPublisher interface {
	Publish(update domain.PriceUpdate)
}

type FanOut struct {
	postgres chan<- domain.PriceUpdate
	latest   LatestPublisher
}

func NewFanOut(postgres chan<- domain.PriceUpdate, latest LatestPublisher) *FanOut {
	return &FanOut{
		postgres: postgres,
		latest:   latest,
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

			f.latest.Publish(update)

			select {
			case <-ctx.Done():
				return
			case f.postgres <- update:
			}
		}
	}
}
