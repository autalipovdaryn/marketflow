package exchange

import "context"

// Exchange represents a market data source.
type Exchange interface {
	Start(ctx context.Context) error
}
