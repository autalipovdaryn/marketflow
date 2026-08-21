package processing

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/market"
)

func waitForUpdate(t *testing.T, store *market.Store, pair domain.Pair) domain.PriceUpdate {
	t.Helper()

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		if update, ok := store.Get(pair); ok {
			return update
		}

		time.Sleep(time.Millisecond)
	}

	t.Fatal("timeout waiting for update")
	return domain.PriceUpdate{}
}

func TestProcessor_ValidUpdate(t *testing.T) {

	update := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100101,
		Timestamp: time.Now(),
	}

	store := market.New()

	validator := NewValidator(5 * time.Second)

	updates := make(chan domain.PriceUpdate)

	processor := New(updates, store, *validator, slog.Default())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		processor.Start(ctx)
	}()

	updates <- update

	gotUpdate := waitForUpdate(t, store, update.Pair)

	if gotUpdate != update {
		t.Fatalf("got update %+v, want %+v", gotUpdate, update)
	}

}

func TestProcessor_InvalidUpdate(t *testing.T) {
	invalidUpdate := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "binance",
		Price:     -100,
		Timestamp: time.Now(),
	}

	store := market.New()

	validator := NewValidator(5 * time.Second)

	updates := make(chan domain.PriceUpdate)

	processor := New(updates, store, *validator, slog.Default())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		processor.Start(ctx)
	}()

	updates <- invalidUpdate

	time.Sleep(10 * time.Millisecond)

	if _, ok := store.Get(invalidUpdate.Pair); ok {
		t.Fatal("invalid update was written to store")
	}

}

func TestProcessor_ContinuesAfterInvalidUpdate(t *testing.T) {
	invalidUpdate := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "binance",
		Price:     -100,
		Timestamp: time.Now(),
	}

	validUpdate := domain.PriceUpdate{
		Pair:      "ETHUSDT",
		Exchange:  "exchange1",
		Price:     100101,
		Timestamp: time.Now(),
	}

	store := market.New()
	validator := NewValidator(5 * time.Second)
	updates := make(chan domain.PriceUpdate)

	processor := New(updates, store, *validator, slog.Default())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go processor.Start(ctx)

	updates <- invalidUpdate
	updates <- validUpdate

	gotUpdate := waitForUpdate(t, store, validUpdate.Pair)

	if gotUpdate != validUpdate {
		t.Fatalf("got update %+v, want %+v", gotUpdate, validUpdate)
	}

	if _, ok := store.Get(invalidUpdate.Pair); ok {
		t.Fatal("invalid update was written to store")
	}
}
