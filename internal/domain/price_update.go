package domain

import "time"

type Pair string

type Exchange string

type PriceUpdate struct {
	Pair      Pair
	Exchange  Exchange
	Price     int64
	Timestamp time.Time
}
