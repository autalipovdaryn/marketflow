package market

import (
	"sync"
	"testing"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

func TestStore_UpdateAndGet(t *testing.T) {
	store := New()
	price1 := domain.PriceUpdate{
		Pair:     "BTCUSDT",
		Exchange: "exchange1",
		Price:    100000,
	}

	store.Update(price1)

	update, ok := store.Get(price1.Pair)
	if update != price1 || !ok {
		t.Errorf("got %v; want %v", update, price1)
	}
}

func TestStore_UpdateReplacesPreviousValue(t *testing.T) {
	store := New()
	price1 := domain.PriceUpdate{
		Pair:     "BTCUSDT",
		Exchange: "exchange1",
		Price:    100000,
	}
	store.Update(price1)

	price2 := domain.PriceUpdate{
		Pair:     "BTCUSDT",
		Exchange: "exchange1",
		Price:    101000,
	}
	store.Update(price2)

	update, ok := store.Get(price2.Pair)
	if update != price2 || !ok {
		t.Errorf("got %v; want %v", update, price2)
	}
}

func TestStore_GetUnknownPair(t *testing.T) {
	store := New()

	_, ok := store.Get("Unknown")
	if ok {
		t.Errorf("got %v; want; %v", ok, false)
	}
}

func TestStore_ConcurrentAccess(t *testing.T) {
	store := New()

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
			store.Update(price1)
		}()
	}

	for range 10 {
		wg.Add(1)

		go func() {
			defer wg.Done()
			store.Update(price2)
		}()
	}

	for range 10 {
		wg.Add(1)

		go func() {
			defer wg.Done()
			store.Get(price1.Pair)
		}()
	}

	wg.Wait()
}
