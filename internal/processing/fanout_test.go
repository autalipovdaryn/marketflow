package processing

import (
	"context"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

func TestFanOut_ForwardsUpdate(t *testing.T) {

	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	postgres := make(chan domain.PriceUpdate)
	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fanout := NewFanOut(postgres)

	go func() {
		fanout.Start(ctx, updates)
	}()

	updates <- update

	res := <-postgres
	if res != update {
		t.Fatalf("got: %v; want: %v", res, update)
	}

}

func TestFanOut_ForwardsMultipleUpdates(t *testing.T) {
	update1 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	update2 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "ETHUSDT",
		Price:     3000,
		Timestamp: time.Now(),
	}

	update3 := domain.PriceUpdate{
		Exchange:  "exchange2",
		Pair:      "BTCUSDT",
		Price:     100101,
		Timestamp: time.Now(),
	}

	postgres := make(chan domain.PriceUpdate)
	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fanout := NewFanOut(postgres)

	go func() {
		fanout.Start(ctx, updates)
	}()

	go func() {
		updates <- update1
		updates <- update2
		updates <- update3
	}()

	res1 := <-postgres
	if res1 != update1 {
		t.Fatalf("got: %v; want: %v", res1, update1)
	}

	res2 := <-postgres
	if res2 != update2 {
		t.Fatalf("got: %v; want: %v", res2, update2)
	}

	res3 := <-postgres
	if res3 != update3 {
		t.Fatalf("got: %v; want: %v", res3, update3)
	}

}

func TestFanOut_StopsOnInputClose(t *testing.T) {
	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	postgres := make(chan domain.PriceUpdate)
	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fanout := NewFanOut(postgres)

	fanoutDone := make(chan struct{})
	go func() {
		defer close(fanoutDone)
		fanout.Start(ctx, updates)
	}()

	updates <- update

	res := <-postgres
	if res != update {
		t.Fatalf("got: %v; want: %v", res, update)
	}

	close(updates)
	select {
	case <-fanoutDone:
	case <-time.After(time.Second):
		t.Fatal("fan out did not stopped after close input chanel")
	}

}

func TestFanOut_StopsOnContextCancel(t *testing.T) {
	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100000,
		Timestamp: time.Now(),
	}

	postgres := make(chan domain.PriceUpdate)
	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())

	fanout := NewFanOut(postgres)

	fanoutDone := make(chan struct{})
	go func() {
		defer close(fanoutDone)
		fanout.Start(ctx, updates)
	}()

	updates <- update

	cancel()
	select {
	case <-fanoutDone:
	case <-time.After(time.Second):
		t.Fatal("fan out did not stopped after cancel context")
	}
}
