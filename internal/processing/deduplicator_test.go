package processing

import (
	"sync"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

func TestDeduplicator_FirstUpdate(t *testing.T) {
	update := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100101,
		Timestamp: time.Now(),
	}

	deduplicator := NewDeduplicator()

	if deduplicator.IsDuplicate(update) {
		t.Fatal("read first update like duplicate")
	}
}

func TestDeduplicator_DuplicateUpdates(t *testing.T) {
	update := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100101,
		Timestamp: time.Now(),
	}

	deduplicator := NewDeduplicator()

	if deduplicator.IsDuplicate(update) {
		t.Fatal("read first update like duplicate")
	}

	if !deduplicator.IsDuplicate(update) {
		t.Fatal("did not detected duplicate")
	}

}

func TestDeduplicator_NotDuplicateUpdates(t *testing.T) {
	update1 := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100101,
		Timestamp: time.Now(),
	}

	update2 := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100100,
		Timestamp: time.Now(),
	}

	deduplicator := NewDeduplicator()

	if deduplicator.IsDuplicate(update1) {
		t.Fatal("read first update like duplicate")
	}

	if deduplicator.IsDuplicate(update2) {
		t.Fatal("read new update like duplicate")
	}

}

func TestDeduplicator_NotDuplicateUpdatesAfterChanging(t *testing.T) {
	update1 := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100101,
		Timestamp: time.Now(),
	}

	update2 := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100100,
		Timestamp: time.Now(),
	}

	deduplicator := NewDeduplicator()

	if deduplicator.IsDuplicate(update1) {
		t.Fatal("read first update like duplicate")
	}

	if deduplicator.IsDuplicate(update2) {
		t.Fatal("read new update like duplicate")
	}

	if deduplicator.IsDuplicate(update1) {
		t.Fatal("read new update like duplicate")
	}

}

func TestDeduplicator_SamePairsOnOtherExchanges(t *testing.T) {
	update1 := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange1",
		Price:     100101,
		Timestamp: time.Now(),
	}

	update2 := domain.PriceUpdate{
		Pair:      "BTCUSDT",
		Exchange:  "exchange2",
		Price:     100101,
		Timestamp: time.Now(),
	}

	deduplicator := NewDeduplicator()

	if deduplicator.IsDuplicate(update1) {
		t.Fatal("read first update like duplicate")
	}

	if deduplicator.IsDuplicate(update2) {
		t.Fatal("read new update like duplicate")
	}

}

func TestDeduplicator_ConcurrentAccess(t *testing.T) {
	deduplicator := NewDeduplicator()

	price1 := domain.PriceUpdate{
		Pair:     "BTCUSDT",
		Exchange: "exchange1",
		Price:    100000,
	}

	price2 := domain.PriceUpdate{
		Pair:     "BTCUSDT",
		Exchange: "exchange2",
		Price:    101000,
	}

	var wg sync.WaitGroup

	for range 10 {
		wg.Add(1)

		go func() {
			defer wg.Done()
			deduplicator.IsDuplicate(price1)
		}()
	}

	for range 10 {
		wg.Add(1)

		go func() {
			defer wg.Done()
			deduplicator.IsDuplicate(price2)
		}()
	}

	for range 10 {
		wg.Add(1)

		go func() {
			defer wg.Done()
			deduplicator.IsDuplicate(price1)
		}()
	}

	wg.Wait()
}
