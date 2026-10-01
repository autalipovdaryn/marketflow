package processing

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type fakeLatestPriceSink struct {
	mu sync.Mutex

	writes   []domain.PriceUpdate
	attempts int

	block   chan struct{}
	started chan domain.PriceUpdate

	failures int
}

func newFakeLatestPriceSink() *fakeLatestPriceSink {
	return &fakeLatestPriceSink{
		started: make(chan domain.PriceUpdate, 100),
	}
}

func (s *fakeLatestPriceSink) Attempts() int {
	return s.attempts
}

func (s *fakeLatestPriceSink) SetLatest(
	ctx context.Context,
	update domain.PriceUpdate,
) error {

	select {
	case s.started <- update:
	case <-ctx.Done():
		return ctx.Err()
	}

	s.mu.Lock()
	s.attempts++
	s.mu.Unlock()

	if s.block != nil {
		select {
		case <-s.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.failures > 0 {
		s.failures--
		return errors.New("redis unavailable")
	}

	s.writes = append(s.writes, update)

	return nil
}

func (s *fakeLatestPriceSink) Writes() []domain.PriceUpdate {
	s.mu.Lock()
	defer s.mu.Unlock()

	result := make([]domain.PriceUpdate, len(s.writes))
	copy(result, s.writes)

	return result
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func waitForWrites(
	t *testing.T,
	sink *fakeLatestPriceSink,
	count int,
) []domain.PriceUpdate {
	t.Helper()

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		writes := sink.Writes()

		if len(writes) >= count {
			return writes
		}

		time.Sleep(time.Millisecond)
	}

	t.Fatalf("timeout waiting for %d writes", count)

	return nil
}

func TestLatestWriter_WritesUpdate(t *testing.T) {
	sink := newFakeLatestPriceSink()

	writer := NewLatestWriter(
		sink,
		time.Millisecond,
		testLogger(),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go writer.Start(ctx)

	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100,
		Timestamp: time.Now(),
	}

	writer.Publish(update)

	writes := waitForWrites(t, sink, 1)

	if writes[0] != update {
		t.Fatalf(
			"unexpected update: got %+v, want %+v",
			writes[0],
			update,
		)
	}
}

func TestLatestWriter_CoalescesUpdates(t *testing.T) {
	sink := newFakeLatestPriceSink()

	sink.block = make(chan struct{})

	writer := NewLatestWriter(
		sink,
		time.Millisecond,
		testLogger(),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go writer.Start(ctx)

	first := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100,
		Timestamp: time.Now(),
	}

	writer.Publish(first)

	select {
	case started := <-sink.started:
		if started != first {
			t.Fatalf(
				"unexpected first update: got %+v, want %+v",
				started,
				first,
			)
		}

	case <-time.After(time.Second):
		t.Fatal("timeout waiting for first redis write")
	}

	update101 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     101,
		Timestamp: first.Timestamp.Add(time.Millisecond),
	}

	update102 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     102,
		Timestamp: first.Timestamp.Add(2 * time.Millisecond),
	}

	update103 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     103,
		Timestamp: first.Timestamp.Add(3 * time.Millisecond),
	}

	writer.Publish(update101)
	writer.Publish(update102)
	writer.Publish(update103)

	close(sink.block)

	writes := waitForWrites(t, sink, 2)

	if writes[0] != first {
		t.Fatalf(
			"unexpected first write: got %+v, want %+v",
			writes[0],
			first,
		)
	}

	if writes[1] != update103 {
		t.Fatalf(
			"latest update was not coalesced: got %+v, want %+v",
			writes[1],
			update103,
		)
	}

	if len(writes) != 2 {
		t.Fatalf(
			"unexpected number of writes: got %d, want 2",
			len(writes),
		)
	}
}

func TestLatestWriter_DoesNotStarveOtherMarkets(t *testing.T) {
	sink := newFakeLatestPriceSink()
	sink.block = make(chan struct{})

	writer := NewLatestWriter(
		sink,
		time.Millisecond,
		testLogger(),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go writer.Start(ctx)

	now := time.Now()

	btc100 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100,
		Timestamp: now,
	}

	writer.Publish(btc100)

	select {
	case <-sink.started:
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for BTC write to start")
	}

	for price := 101.0; price <= 110; price++ {
		writer.Publish(domain.PriceUpdate{
			Exchange:  "exchange1",
			Pair:      "BTCUSDT",
			Price:     price,
			Timestamp: now.Add(time.Duration(price) * time.Millisecond),
		})
	}

	eth := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "ETHUSDT",
		Price:     3000,
		Timestamp: now,
	}

	sol := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "SOLUSDT",
		Price:     150,
		Timestamp: now,
	}

	writer.Publish(eth)
	writer.Publish(sol)

	close(sink.block)

	writes := waitForWrites(t, sink, 4)

	var (
		foundETH bool
		foundSOL bool
	)

	for _, update := range writes {
		switch update.Pair {
		case "ETHUSDT":
			foundETH = true
		case "SOLUSDT":
			foundSOL = true
		}
	}

	if !foundETH {
		t.Fatal("ETHUSDT was starved")
	}

	if !foundSOL {
		t.Fatal("SOLUSDT was starved")
	}
}

func TestLatestWriter_RetriesAfterError(t *testing.T) {
	sink := newFakeLatestPriceSink()
	sink.failures = 1

	writer := NewLatestWriter(
		sink,
		time.Millisecond,
		testLogger(),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go writer.Start(ctx)

	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100,
		Timestamp: time.Now(),
	}

	writer.Publish(update)

	writes := waitForWrites(t, sink, 1)

	if writes[0] != update {
		t.Fatalf(
			"unexpected update after retry: got %+v, want %+v",
			writes[0],
			update,
		)
	}

	// Первая попытка должна была упасть, вторая — успешно записать.
	// started фиксирует обе попытки SetLatest.
	if sink.Attempts() < 2 {
		t.Fatalf("expected at least 2 attempts")
	}

	sink.mu.Lock()
	failures := sink.failures
	sink.mu.Unlock()

	if failures != 0 {
		t.Fatalf("expected failed attempt to be consumed")
	}
}

func TestLatestWriter_StaleReadyEntryDoesNotWriteZeroValue(t *testing.T) {
	sink := newFakeLatestPriceSink()
	sink.block = make(chan struct{})

	writer := NewLatestWriter(
		sink,
		time.Millisecond,
		testLogger(),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go writer.Start(ctx)

	now := time.Now()

	first := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100,
		Timestamp: now,
	}

	writer.Publish(first)

	select {
	case <-sink.started:
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for first write")
	}

	// Пока Redis пишет BTC=100, ключ снова попадает в ready.
	writer.Publish(domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     101,
		Timestamp: now.Add(time.Millisecond),
	})

	// Возвращаем состояние к точно такому же PriceUpdate,
	// который сейчас уже записывается.
	writer.Publish(first)

	close(sink.block)

	writes := waitForWrites(t, sink, 1)

	// Даём writer шанс обработать stale ready entry.
	time.Sleep(20 * time.Millisecond)

	writes = sink.Writes()

	if len(writes) != 1 {
		t.Fatalf(
			"unexpected writes: got %d, want 1; writes=%+v",
			len(writes),
			writes,
		)
	}

	if writes[0] != first {
		t.Fatalf(
			"unexpected write: got %+v, want %+v",
			writes[0],
			first,
		)
	}

	for _, update := range writes {
		if update == (domain.PriceUpdate{}) {
			t.Fatal("writer wrote zero-value PriceUpdate")
		}
	}
}

func TestLatestWriter_StopsOnContextCancel(t *testing.T) {
	sink := newFakeLatestPriceSink()

	writer := NewLatestWriter(
		sink,
		time.Millisecond,
		testLogger(),
	)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})

	go func() {
		defer close(done)
		writer.Start(ctx)
	}()

	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("LatestWriter did not stop after context cancellation")
	}
}

func TestLatestWriter_ConcurrentPublish(t *testing.T) {
	sink := newFakeLatestPriceSink()

	writer := NewLatestWriter(
		sink,
		time.Millisecond,
		testLogger(),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go writer.Start(ctx)

	const goroutines = 20
	const updatesPerGoroutine = 100

	var wg sync.WaitGroup

	for i := 0; i < goroutines; i++ {
		wg.Add(1)

		go func(worker int) {
			defer wg.Done()

			for j := 0; j < updatesPerGoroutine; j++ {
				writer.Publish(domain.PriceUpdate{
					Exchange: "exchange1",
					Pair:     domain.Pair("BTCUSDT"),
					Price:    float64(worker*updatesPerGoroutine + j + 1),

					Timestamp: time.Now(),
				})
			}
		}(i)
	}

	wg.Wait()

	// Нам здесь важно прежде всего, чтобы не было data race / panic / deadlock.
	// Фактическое число Redis writes специально не фиксируем:
	// coalescing делает его scheduler-dependent.
	waitForWrites(t, sink, 1)
}
