package domain

import "time"

type Pair string

type Exchange string

type PriceUpdate struct {
	Pair     Pair
	Exchange Exchange

	// (we temporarily made a float for simplicity.)
	// Price stored in smallest units.
	Price     float64
	Timestamp time.Time
}
