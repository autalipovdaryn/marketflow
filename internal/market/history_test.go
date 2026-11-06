package market

import (
	"sync"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

func TestHistory_AddOutOfOrderKeepsSorted(t *testing.T) {
	history := NewHistory(time.Minute)

	base := time.Now()

	history.Add(domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100,
		Timestamp: base,
	})

	history.Add(domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     300,
		Timestamp: base.Add(2 * time.Second),
	})

	history.Add(domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     200,
		Timestamp: base.Add(time.Second),
	})

	got := history.Get("exchange1", "BTCUSDT")

	if len(got) != 3 {
		t.Fatalf("got %d updates; want 3", len(got))
	}

	if got[0].Price != 100 {
		t.Fatalf("got first price %f; want 100", got[0].Price)
	}

	if got[1].Price != 200 {
		t.Fatalf("got second price %f; want 200", got[1].Price)
	}

	if got[2].Price != 300 {
		t.Fatalf("got third price %f; want 300", got[2].Price)
	}
}

func TestHistory_Add(t *testing.T) {
	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	history := NewHistory(time.Minute)

	history.Add(update)

	updates := history.Get(update.Exchange, update.Pair)

	if len(updates) != 1 {
		t.Fatalf("got %d updates; want 1", len(updates))
	}

	if updates[0] != update {
		t.Errorf("got %v; want %v", updates[0], update)
	}
}

func TestHistory_MultipleUpdates(t *testing.T) {
	update1 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	update2 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100101,
		Timestamp: time.Now(),
	}

	history := NewHistory(time.Minute)

	history.Add(update1)

	history.Add(update2)

	updates := history.Get(update1.Exchange, update1.Pair)

	if len(updates) != 2 {
		t.Fatalf("got %d updates; want 2", len(updates))
	}

	if updates[0] != update1 {
		t.Errorf("got %v; want %v", updates[0], update1)
	}

	if updates[1] != update2 {
		t.Errorf("got %v; want %v", updates[1], update2)
	}
}

func TestHistory_SeparateExchanges(t *testing.T) {
	update1 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	update2 := domain.PriceUpdate{
		Exchange:  "exchange2",
		Pair:      "BTCUSDT",
		Price:     100101,
		Timestamp: time.Now(),
	}

	history := NewHistory(time.Minute)

	history.Add(update1)

	history.Add(update2)

	updates := history.Get(update1.Exchange, update1.Pair)

	if len(updates) != 1 {
		t.Fatalf("got %d updates; want 1", len(updates))
	}

	if updates[0] != update1 {
		t.Errorf("got %v; want %v", updates[0], update1)
	}

	updates = history.Get(update2.Exchange, update2.Pair)

	if len(updates) != 1 {
		t.Fatalf("got %d updates; want 1", len(updates))
	}

	if updates[0] != update2 {
		t.Errorf("got %v; want %v", updates[0], update2)
	}
}

func TestHistory_RemovesExpiredUpdates(t *testing.T) {
	update1 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	update2 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100101,
		Timestamp: time.Now().Add(time.Minute * 2),
	}

	history := NewHistory(time.Minute)

	history.Add(update1)

	history.Add(update2)

	updates := history.Get(update1.Exchange, update1.Pair)

	if len(updates) != 1 {
		t.Errorf("did not remove expired update in history; exchange %v; pair %v; timestamp %v", update1.Exchange, update1.Pair, update1.Timestamp)
	}

	if updates[0] != update2 {
		t.Errorf("got %v; want %v", updates[0], update2)
	}
}

func TestHistory_KeepsUpdateOnWindowBoundary(t *testing.T) {
	base := time.Now()

	update1 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: base,
	}

	update2 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100100,
		Timestamp: base.Add(time.Minute),
	}

	history := NewHistory(time.Minute)

	history.Add(update1)
	history.Add(update2)

	updates := history.Get(update1.Exchange, update1.Pair)

	if len(updates) != 2 {
		t.Fatalf("got %d updates; want 2", len(updates))
	}
}

func TestHistory_GetUnknownKey(t *testing.T) {
	history := NewHistory(time.Minute)

	updates := history.Get("unknown", "key")

	if len(updates) != 0 {
		t.Errorf("got %v; want []", updates)
	}
}

func TestHistory_GetReturnsCopy(t *testing.T) {
	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	history := NewHistory(time.Minute)
	history.Add(update)

	updates := history.Get(update.Exchange, update.Pair)

	if len(updates) != 1 {
		t.Fatalf("got %d updates; want 1", len(updates))
	}

	updates[0].Price = 1

	got := history.Get(update.Exchange, update.Pair)

	if got[0] != update {
		t.Fatalf("history was modified through returned slice: got %v; want %v", got[0], update)
	}
}

func TestHistory_ConcurrentAccess(t *testing.T) {
	history := NewHistory(time.Minute)

	price1 := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100000,
		Timestamp: time.Now(),
	}

	price2 := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange2",
		Price:     101000,
		Timestamp: time.Now(),
	}

	var wg sync.WaitGroup

	for range 10 {
		wg.Add(1)

		go func() {
			defer wg.Done()
			history.Add(price1)
		}()
	}

	for range 10 {
		wg.Add(1)

		go func() {
			defer wg.Done()
			history.Add(price2)
		}()
	}

	for range 10 {
		wg.Add(1)

		go func() {
			defer wg.Done()
			history.Get(price1.Exchange, price1.Pair)
		}()
	}

	wg.Wait()

	updates1 := history.Get(price1.Exchange, price1.Pair)
	if len(updates1) != 10 {
		t.Fatalf("got %d updates for exchange1; want 10", len(updates1))
	}

	updates2 := history.Get(price2.Exchange, price2.Pair)
	if len(updates2) != 10 {
		t.Fatalf("got %d updates for exchange2; want 10", len(updates2))
	}
}

func TestHistory_AcceptsOutOfOrderUpdateInsideWindow(t *testing.T) {
	base := time.Now()

	update1 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: base.Add(50 * time.Second),
	}

	update2 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100100,
		Timestamp: base.Add(30 * time.Second),
	}

	history := NewHistory(time.Minute)

	history.Add(update1)
	history.Add(update2)

	updates := history.Get(update1.Exchange, update1.Pair)

	if len(updates) != 2 {
		t.Fatalf("got %d updates; want 2", len(updates))
	}

	if updates[0] != update2 {
		t.Errorf("got %v; want %v", updates[0], update2)
	}

	if updates[1] != update1 {
		t.Errorf("got %v; want %v", updates[1], update1)
	}
}

func TestHistory_DropsOutOfOrderUpdateOutsideWindow(t *testing.T) {
	base := time.Now()

	latest := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: base.Add(2 * time.Minute),
	}

	late := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     99900,
		Timestamp: base,
	}

	history := NewHistory(time.Minute)

	history.Add(latest)
	history.Add(late)

	updates := history.Get(latest.Exchange, latest.Pair)

	if len(updates) != 1 {
		t.Fatalf("got %d updates; want 1", len(updates))
	}

	if updates[0] != latest {
		t.Errorf("got %v; want %v", updates[0], latest)
	}
}

func TestHistory_KeepsUpdatesSortedByTimestamp(t *testing.T) {
	base := time.Now()

	update1 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100200,
		Timestamp: base.Add(20 * time.Second),
	}

	update2 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100300,
		Timestamp: base.Add(30 * time.Second),
	}

	update3 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100100,
		Timestamp: base.Add(10 * time.Second),
	}

	history := NewHistory(time.Minute)

	history.Add(update1)
	history.Add(update2)
	history.Add(update3)

	updates := history.Get(update1.Exchange, update1.Pair)

	if len(updates) != 3 {
		t.Fatalf("got %d updates; want 3", len(updates))
	}

	if updates[0] != update3 {
		t.Errorf("updates[0] = %v; want %v", updates[0], update3)
	}

	if updates[1] != update1 {
		t.Errorf("updates[1] = %v; want %v", updates[1], update1)
	}

	if updates[2] != update2 {
		t.Errorf("updates[2] = %v; want %v", updates[2], update2)
	}
}
