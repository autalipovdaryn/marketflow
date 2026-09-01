package market

import (
	"sync"
	"testing"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

func TestStore_UpdateAndGet(t *testing.T) {
	store := New()

	price := domain.PriceUpdate{
		Pair:     "BTCUSDT",
		Exchange: "exchange1",
		Price:    100000,
	}

	store.Update(price)

	update, ok := store.Get(price.Exchange, price.Pair)
	if !ok {
		t.Fatal("expected price in store")
	}

	if update != price {
		t.Errorf("got %v; want %v", update, price)
	}
}

func TestStore_UpdateReplacesPreviousValue(t *testing.T) {
	store := New()

	price1 := domain.PriceUpdate{
		Pair:     "BTCUSDT",
		Exchange: "exchange1",
		Price:    100000,
	}

	price2 := domain.PriceUpdate{
		Pair:     "BTCUSDT",
		Exchange: "exchange1",
		Price:    101000,
	}

	store.Update(price1)
	store.Update(price2)

	update, ok := store.Get(price2.Exchange, price2.Pair)
	if !ok {
		t.Fatal("expected price in store")
	}

	if update != price2 {
		t.Errorf("got %v; want %v", update, price2)
	}
}

func TestStore_SeparateExchanges(t *testing.T) {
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

	store.Update(price1)
	store.Update(price2)

	update1, ok := store.Get(price1.Exchange, price1.Pair)
	if !ok {
		t.Fatal("expected exchange1 price in store")
	}

	if update1 != price1 {
		t.Errorf("got %v; want %v", update1, price1)
	}

	update2, ok := store.Get(price2.Exchange, price2.Pair)
	if !ok {
		t.Fatal("expected exchange2 price in store")
	}

	if update2 != price2 {
		t.Errorf("got %v; want %v", update2, price2)
	}
}

func TestStore_GetUnknownMarket(t *testing.T) {
	store := New()

	_, ok := store.Get("unknown", "BTCUSDT")
	if ok {
		t.Fatal("expected market to be absent")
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
			store.Get(price1.Exchange, price1.Pair)
		}()
	}

	wg.Wait()

	update1, ok := store.Get(price1.Exchange, price1.Pair)
	if !ok {
		t.Fatal("expected exchange1 price in store")
	}

	if update1 != price1 {
		t.Errorf("got %v; want %v", update1, price1)
	}

	update2, ok := store.Get(price2.Exchange, price2.Pair)
	if !ok {
		t.Fatal("expected exchange2 price in store")
	}

	if update2 != price2 {
		t.Errorf("got %v; want %v", update2, price2)
	}
}
