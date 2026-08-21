package processing

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

func TestValidator_Validate(t *testing.T) {
	tests := []struct {
		name    string
		update  domain.PriceUpdate
		wantErr error
	}{
		{
			name: "valid update",
			update: domain.PriceUpdate{
				Pair:      "BTCUSDT",
				Exchange:  "exchange1",
				Price:     100101,
				Timestamp: time.Now(),
			},
			wantErr: nil,
		},
		{
			name: "empty pair",
			update: domain.PriceUpdate{
				Pair:      "",
				Exchange:  "exchange1",
				Price:     100101,
				Timestamp: time.Now(),
			},
			wantErr: ErrEmptyPair,
		},
		{
			name: "empty exchange",
			update: domain.PriceUpdate{
				Pair:      "BTCUSDT",
				Exchange:  "",
				Price:     100101,
				Timestamp: time.Now(),
			},
			wantErr: ErrEmptyExchange,
		},
		{
			name: "invalid price",
			update: domain.PriceUpdate{
				Pair:      "BTCUSDT",
				Exchange:  "exchange1",
				Price:     -100,
				Timestamp: time.Now(),
			},
			wantErr: ErrInvalidPrice,
		},
		{
			name: "zero price",
			update: domain.PriceUpdate{
				Pair:      "BTCUSDT",
				Exchange:  "exchange1",
				Price:     0,
				Timestamp: time.Now(),
			},
			wantErr: ErrInvalidPrice,
		},
		{
			name: "NaN price",
			update: domain.PriceUpdate{
				Pair:      "BTCUSDT",
				Exchange:  "exchange1",
				Price:     math.NaN(),
				Timestamp: time.Now(),
			},
			wantErr: ErrInvalidPrice,
		},
		{
			name: "+Inf price",
			update: domain.PriceUpdate{
				Pair:      "BTCUSDT",
				Exchange:  "exchange1",
				Price:     math.Inf(1),
				Timestamp: time.Now(),
			},
			wantErr: ErrInvalidPrice,
		},
		{
			name: "-Inf price",
			update: domain.PriceUpdate{
				Pair:      "BTCUSDT",
				Exchange:  "exchange1",
				Price:     math.Inf(-1),
				Timestamp: time.Now(),
			},
			wantErr: ErrInvalidPrice,
		},
		{
			name: "invalid timestamp",
			update: domain.PriceUpdate{
				Pair:      "BTCUSDT",
				Exchange:  "exchange1",
				Price:     100101,
				Timestamp: time.Now().Add(time.Hour * 100),
			},
			wantErr: ErrInvalidTimestamp,
		},
		{
			name: "zero timestamp",
			update: domain.PriceUpdate{
				Pair:     "BTCUSDT",
				Exchange: "exchange1",
				Price:    100101,
			},
			wantErr: ErrInvalidTimestamp,
		},
		{
			name: "timestamp within allowed future skew",
			update: domain.PriceUpdate{
				Pair:      "BTCUSDT",
				Exchange:  "exchange1",
				Price:     100101,
				Timestamp: time.Now().Add(4 * time.Second),
			},
			wantErr: nil,
		},
		{
			name: "timestamp exceeds allowed future skew",
			update: domain.PriceUpdate{
				Pair:      "BTCUSDT",
				Exchange:  "exchange1",
				Price:     100101,
				Timestamp: time.Now().Add(6 * time.Second),
			},
			wantErr: ErrInvalidTimestamp,
		},
	}

	validator := NewValidator(5 * time.Second)

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			gotErr := validator.Validate(test.update)
			if !errors.Is(gotErr, test.wantErr) {
				t.Errorf("got: %v; want: %v", gotErr, test.wantErr)
			}
		})
	}

}
