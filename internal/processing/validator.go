package processing

import (
	"errors"
	"math"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

var (
	ErrEmptyPair        = errors.New("pair is empty")
	ErrEmptyExchange    = errors.New("exchange is empty")
	ErrInvalidPrice     = errors.New("invalid price")
	ErrInvalidTimestamp = errors.New("invalid timestamp")
)

type Validator struct {
	maxFutureSkew time.Duration
}

func NewValidator(maxFutureSkew time.Duration) *Validator {
	return &Validator{
		maxFutureSkew: maxFutureSkew,
	}
}

func (v *Validator) Validate(update domain.PriceUpdate) error {
	if update.Pair == "" {
		return ErrEmptyPair
	}

	if update.Exchange == "" {
		return ErrEmptyExchange
	}

	if math.IsNaN(update.Price) || math.IsInf(update.Price, 0) || update.Price <= 0 {
		return ErrInvalidPrice
	}

	if update.Timestamp.IsZero() {
		return ErrInvalidTimestamp
	}

	if update.Timestamp.After(time.Now().Add(v.maxFutureSkew)) {
		return ErrInvalidTimestamp
	}

	return nil
}
