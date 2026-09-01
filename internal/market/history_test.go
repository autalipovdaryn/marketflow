package market

import (
	"sync"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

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
		t.Errorf("did not write in history; exchange %v; pair %v", update1.Exchange, update1.Pair)
	}

	if updates[0] != update1 {
		t.Errorf("got %v; want %v", updates[0], update1)
	}

	updates = history.Get(update2.Exchange, update2.Pair)

	if len(updates) != 1 {
		t.Errorf("did not write in history; exchange %v; pair %v", update2.Exchange, update2.Pair)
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
