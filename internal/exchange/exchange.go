package exchange

import (
	"context"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

// Exchange represents a market data source.
type Exchange interface {
	Name() string
	Start(ctx context.Context, updates chan<- domain.PriceUpdate) error
}
