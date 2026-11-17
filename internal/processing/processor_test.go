package processing

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/market"
	"github.com/autalipovdaryn/marketflow/internal/monitoring"
)

func newTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func waitForUpdate(
	t *testing.T,
	store *market.Store,
	exchange domain.Exchange,
	pair domain.Pair,
) domain.PriceUpdate {
	t.Helper()

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		if update, ok := store.Get(exchange, pair); ok {
			return update
		}

		time.Sleep(time.Millisecond)
	}

	t.Fatal("timeout waiting for update")
	return domain.PriceUpdate{}
}

func waitForExpectedUpdate(
	t *testing.T,
	store *market.Store,
	expected domain.PriceUpdate,
) {
	t.Helper()

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		update, ok := store.Get(expected.Exchange, expected.Pair)
		if ok && update == expected {
			return
		}

		time.Sleep(time.Millisecond)
	}

	t.Fatalf("timeout waiting for update %+v", expected)
}

func waitForProcessedTotal(
	t *testing.T,
	processor *Processor,
	want uint64,
) {
	t.Helper()

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		if got := processor.ProcessedTotal(); got == want {
			return
		}

		time.Sleep(time.Millisecond)
	}

	t.Fatalf(
		"timeout waiting for processed total: got %d; want %d",
		processor.ProcessedTotal(),
		want,
	)
}

func TestProcessor_ValidUpdate(t *testing.T) {
	update := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100101,
		Timestamp: time.Now(),
	}

	store := market.New()
	deduplicator := NewDeduplicator()
	validator := NewValidator(5 * time.Second)
	updates := make(chan domain.PriceUpdate)
	persist := make(chan domain.PriceUpdate, 10)
	history := market.NewHistory(time.Minute)

	latencyRecorder := monitoring.NewLatencyRecorder()

	processor := New(
		updates,
		persist,
		store,
		history,
		*validator,
		deduplicator,
		newTestLogger(),
	)

	processor.SetLatencyRecorder(latencyRecorder)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go processor.Start(ctx)

	updates <- update

	gotUpdate := waitForUpdate(
		t,
		store,
		update.Exchange,
		update.Pair,
	)

	if gotUpdate != update {
		t.Fatalf("got update %+v, want %+v", gotUpdate, update)
	}

	historyUpdates := history.Get(update.Exchange, update.Pair)
	if len(historyUpdates) != 1 {
		t.Fatalf("got %d; want %d", len(historyUpdates), 1)
	}

	if historyUpdates[0] != update {
		t.Fatalf("got %v; want %v", historyUpdates[0], update)
	}

	if u := <-persist; u != update {
		t.Fatalf("got update %+v, want %+v", u, update)
	}

	if samplesCount := latencyRecorder.Count(); samplesCount != 1 {
		t.Fatalf("got samples count %d, want 1", samplesCount)
	}

	waitForProcessedTotal(t, processor, 1)

}

func TestProcessor_InvalidUpdate(t *testing.T) {
	invalid := domain.PriceUpdate{
		Pair:      "invalid",
		Exchange:  "update",
		Price:     -100,
		Timestamp: time.Now(),
	}

	store := market.New()
	deduplicator := NewDeduplicator()
	validator := NewValidator(5 * time.Second)
	updates := make(chan domain.PriceUpdate)
	persist := make(chan domain.PriceUpdate, 10)
	history := market.NewHistory(time.Minute)

	latencyRecorder := monitoring.NewLatencyRecorder()

	processor := New(
		updates,
		persist,
		store,
		history,
		*validator,
		deduplicator,
		newTestLogger(),
	)

	processor.SetLatencyRecorder(latencyRecorder)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go processor.Start(ctx)

	updates <- invalid

	marker := domain.PriceUpdate{
		Pair:      "ETHUSDT",
		Exchange:  "exchange1",
		Price:     3000,
		Timestamp: time.Now(),
	}

	updates <- marker

	waitForExpectedUpdate(t, store, marker)

	waitForProcessedTotal(t, processor, 1)

	if _, ok := store.Get(invalid.Exchange, invalid.Pair); ok {
		t.Fatal("invalid update was written to store")
	}

	if samplesCount := latencyRecorder.Count(); samplesCount != 1 {
		t.Fatalf("got samples count %d, want 1", samplesCount)
	}
}

func TestProcessor_DuplicateUpdate(t *testing.T) {
	update1 := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100101,
		Timestamp: time.Now(),
	}

	store := market.New()
	deduplicator := NewDeduplicator()
	validator := NewValidator(5 * time.Second)
	updates := make(chan domain.PriceUpdate)
	persist := make(chan domain.PriceUpdate, 10)
	history := market.NewHistory(time.Minute)

	processor := New(
		updates,
		persist,
		store,
		history,
		*validator,
		deduplicator,
		newTestLogger(),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go processor.Start(ctx)

	updates <- update1

	gotUpdate := waitForUpdate(
		t,
		store,
		update1.Exchange,
		update1.Pair,
	)

	if gotUpdate != update1 {
		t.Fatalf("got update %+v, want %+v", gotUpdate, update1)
	}

	duplicate := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100101,
		Timestamp: time.Now().Add(4 * time.Second),
	}

	marker := domain.PriceUpdate{
		Pair:      "ETHUSDT",
		Exchange:  "exchange1",
		Price:     3000,
		Timestamp: time.Now(),
	}

	updates <- duplicate
	updates <- marker

	waitForExpectedUpdate(t, store, marker)

	gotUpdate, ok := store.Get(update1.Exchange, update1.Pair)
	if !ok {
		t.Fatal("expected BTCUSDT in store")
	}

	if gotUpdate != update1 {
		t.Fatalf(
			"duplicate changed store: got %+v; want %+v",
			gotUpdate,
			update1,
		)
	}

	historyUpdates := history.Get(update1.Exchange, update1.Pair)
	if len(historyUpdates) != 1 {
		t.Fatalf("got %d; want %d", len(historyUpdates), 1)
	}

	if historyUpdates[0] != update1 {
		t.Fatalf("got %v; want %v", historyUpdates[0], update1)
	}

	if u := <-persist; u != update1 {
		t.Fatalf("first persisted update = %+v; want %+v", u, update1)
	}

	if u := <-persist; u != marker {
		t.Fatalf("second persisted update = %+v; want %+v", u, marker)
	}

	waitForProcessedTotal(t, processor, 2)
}

func TestProcessor_NotDuplicateUpdates(t *testing.T) {
	update1 := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100101,
		Timestamp: time.Now(),
	}

	store := market.New()
	deduplicator := NewDeduplicator()
	validator := NewValidator(5 * time.Second)
	updates := make(chan domain.PriceUpdate)
	persist := make(chan domain.PriceUpdate, 10)
	history := market.NewHistory(time.Minute)

	processor := New(
		updates,
		persist,
		store,
		history,
		*validator,
		deduplicator,
		newTestLogger(),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go processor.Start(ctx)

	updates <- update1

	waitForExpectedUpdate(t, store, update1)

	gotUpdate, ok := store.Get(update1.Exchange, update1.Pair)
	if !ok {
		t.Fatal("expected BTCUSDT in store")
	}

	if gotUpdate != update1 {
		t.Fatalf("got update %+v, want %+v", gotUpdate, update1)
	}

	update2 := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100100,
		Timestamp: time.Now().Add(4 * time.Second),
	}

	updates <- update2

	waitForExpectedUpdate(t, store, update2)

	gotUpdate, ok = store.Get(update2.Exchange, update2.Pair)
	if !ok {
		t.Fatal("expected BTCUSDT in store")
	}

	if gotUpdate != update2 {
		t.Fatalf("got update %+v, want %+v", gotUpdate, update2)
	}

	historyUpdates := history.Get(
		update1.Exchange,
		update1.Pair,
	)

	if len(historyUpdates) != 2 {
		t.Fatalf("got %d history updates; want 2", len(historyUpdates))
	}

	if historyUpdates[0] != update1 {
		t.Fatalf("got first update %+v; want %+v", historyUpdates[0], update1)
	}

	if historyUpdates[1] != update2 {
		t.Fatalf("got second update %+v; want %+v", historyUpdates[1], update2)
	}

	waitForProcessedTotal(t, processor, 2)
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
	deduplicator := NewDeduplicator()
	validator := NewValidator(5 * time.Second)
	updates := make(chan domain.PriceUpdate)
	persist := make(chan domain.PriceUpdate, 10)
	history := market.NewHistory(time.Minute)

	processor := New(
		updates,
		persist,
		store,
		history,
		*validator,
		deduplicator,
		newTestLogger(),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go processor.Start(ctx)

	updates <- invalidUpdate
	updates <- validUpdate

	gotUpdate := waitForUpdate(
		t,
		store,
		validUpdate.Exchange,
		validUpdate.Pair,
	)

	if gotUpdate != validUpdate {
		t.Fatalf("got update %+v, want %+v", gotUpdate, validUpdate)
	}

	if _, ok := store.Get(
		invalidUpdate.Exchange,
		invalidUpdate.Pair,
	); ok {
		t.Fatal("invalid update was written to store")
	}

	historyUpdates := history.Get(
		invalidUpdate.Exchange,
		invalidUpdate.Pair,
	)

	if len(historyUpdates) != 0 {
		t.Fatalf(
			"invalid update was written to history: got %d updates",
			len(historyUpdates),
		)
	}
	if u := <-persist; u != validUpdate {
		t.Fatalf("got update %+v, want %+v", u, validUpdate)
	}

	waitForProcessedTotal(t, processor, 1)
}
