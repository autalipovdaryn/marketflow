package market

import (
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

// одна цена → min=max=avg, count=1;
// несколько цен → корректные min/max/avg/count;
// неизвестный (exchange,pair) → ok=false;
// одинаковый pair на двух exchanges агрегируется независимо;

func TestAggregator_OnePrice(t *testing.T) {

	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	history := NewHistory(time.Minute)
	aggregator := NewAggregator(history)

	history.Add(update)

	stats, ok := aggregator.Stats(update.Exchange, update.Pair)
	if !ok {
		t.Fatalf("got %v; want true", ok)
	}

	if stats.Exchange != update.Exchange {
		t.Fatalf("got exchange %q; want %q", stats.Exchange, update.Exchange)
	}

	if stats.Pair != update.Pair {
		t.Fatalf("got pair %q; want %q", stats.Pair, update.Pair)
	}

	if stats.Min != update.Price {
		t.Fatalf("got min %v; want %v", stats.Min, update.Price)
	}

	if stats.Max != update.Price {
		t.Fatalf("got max %v; want %v", stats.Max, update.Price)
	}

	if stats.Avg != update.Price {
		t.Fatalf("got avg %v; want %v", stats.Avg, update.Price)
	}

	if stats.Count != 1 {
		t.Fatalf("got count %d; want 1", stats.Count)
	}

}

func TestAggregator_MultiplePrices(t *testing.T) {
	base := time.Now()

	updates := []domain.PriceUpdate{
		{
			Exchange:  "exchange1",
			Pair:      "BTCUSDT",
			Price:     100200,
			Timestamp: base,
		},
		{
			Exchange:  "exchange1",
			Pair:      "BTCUSDT",
			Price:     100000,
			Timestamp: base.Add(time.Second),
		},
		{
			Exchange:  "exchange1",
			Pair:      "BTCUSDT",
			Price:     100050,
			Timestamp: base.Add(2 * time.Second),
		},
	}

	history := NewHistory(time.Minute)
	aggregator := NewAggregator(history)

	for _, update := range updates {
		history.Add(update)
	}

	got, ok := aggregator.Stats("exchange1", "BTCUSDT")
	if !ok {
		t.Fatal("expected stats")
	}

	want := PriceStats{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Min:      100000,
		Max:      100200,
		Avg:      (100200.0 + 100000.0 + 100050.0) / 3,
		Count:    3,
	}

	if got != want {
		t.Fatalf("got %+v; want %+v", got, want)
	}
}

func TestAggregator_UnknownMarket(t *testing.T) {
	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	history := NewHistory(time.Minute)
	aggregator := NewAggregator(history)

	history.Add(update)

	stats, ok := aggregator.Stats("Unknown", "Key")
	if ok {
		t.Fatalf("got %v; want false", ok)
	}

	want := PriceStats{}
	if stats != want {
		t.Fatalf("got %v; want %v", stats, want)
	}
}

func TestAggregator_DifferentExchanges(t *testing.T) {
	update1 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	update2 := domain.PriceUpdate{
		Exchange:  "exchange2",
		Pair:      "BTCUSDT",
		Price:     100050,
		Timestamp: time.Now(),
	}

	history := NewHistory(time.Minute)
	aggregator := NewAggregator(history)

	history.Add(update1)

	history.Add(update2)

	stats1, ok := aggregator.Stats(update1.Exchange, update1.Pair)
	if !ok {
		t.Fatalf("got %v; want true", ok)
	}

	if update1.Price != stats1.Min || stats1.Min != stats1.Max || stats1.Max != stats1.Avg || stats1.Count != 1 {
		t.Fatalf("do not aggregate data correctly; got %+v; want ", stats1)
	}

	stats2, ok := aggregator.Stats(update2.Exchange, update2.Pair)
	if !ok {
		t.Fatalf("got %v; want true", ok)
	}

	if update2.Price != stats2.Min || stats2.Min != stats2.Max || stats2.Max != stats2.Avg || stats2.Count != 1 {
		t.Fatalf("do not aggregate data correctly; got %+v; want ", stats2)
	}

}
