package processing

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type fakeLatestPublisher struct {
	mu      sync.Mutex
	updates []domain.PriceUpdate
}

func (f *fakeLatestPublisher) Publish(update domain.PriceUpdate) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.updates = append(f.updates, update)
}

func (f *fakeLatestPublisher) Updates() []domain.PriceUpdate {
	f.mu.Lock()
	defer f.mu.Unlock()

	result := make([]domain.PriceUpdate, len(f.updates))
	copy(result, f.updates)

	return result
}

func TestFanOut_ForwardsUpdateToBothDownstreams(t *testing.T) {
	postgres := make(chan domain.PriceUpdate, 1)
	latest := &fakeLatestPublisher{}

	fanout := NewFanOut(postgres, latest)

	updates := make(chan domain.PriceUpdate, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go fanout.Start(ctx, updates)

	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100,
		Timestamp: time.Now(),
	}

	updates <- update

	select {
	case got := <-postgres:
		if got != update {
			t.Fatalf(
				"unexpected postgres update: got %+v, want %+v",
				got,
				update,
			)
		}

	case <-time.After(time.Second):
		t.Fatal("timeout waiting for postgres update")
	}

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		got := latest.Updates()

		if len(got) == 1 {
			if got[0] != update {
				t.Fatalf(
					"unexpected latest update: got %+v, want %+v",
					got[0],
					update,
				)
			}

			return
		}

		time.Sleep(time.Millisecond)
	}

	t.Fatal("timeout waiting for latest publisher update")
}

func TestFanOut_ForwardsMultipleUpdates(t *testing.T) {
	const count = 3

	postgres := make(chan domain.PriceUpdate, count)
	latest := &fakeLatestPublisher{}

	fanout := NewFanOut(postgres, latest)

	updates := make(chan domain.PriceUpdate, count)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go fanout.Start(ctx, updates)

	expected := []domain.PriceUpdate{
		{
			Exchange:  "exchange1",
			Pair:      "BTCUSDT",
			Price:     100,
			Timestamp: time.Now(),
		},
		{
			Exchange:  "exchange1",
			Pair:      "ETHUSDT",
			Price:     3000,
			Timestamp: time.Now(),
		},
		{
			Exchange:  "exchange2",
			Pair:      "BTCUSDT",
			Price:     101,
			Timestamp: time.Now(),
		},
	}

	for _, update := range expected {
		updates <- update
	}

	for i, want := range expected {
		select {
		case got := <-postgres:
			if got != want {
				t.Fatalf(
					"unexpected postgres update at index %d: got %+v, want %+v",
					i,
					got,
					want,
				)
			}

		case <-time.After(time.Second):
			t.Fatalf(
				"timeout waiting for postgres update at index %d",
				i,
			)
		}
	}

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		got := latest.Updates()

		if len(got) == len(expected) {
			for i := range expected {
				if got[i] != expected[i] {
					t.Fatalf(
						"unexpected latest update at index %d: got %+v, want %+v",
						i,
						got[i],
						expected[i],
					)
				}
			}

			return
		}

		time.Sleep(time.Millisecond)
	}

	t.Fatalf(
		"timeout waiting for latest publisher updates: got %d, want %d",
		len(latest.Updates()),
		len(expected),
	)
}

func TestFanOut_StopsOnInputClose(t *testing.T) {
	postgres := make(chan domain.PriceUpdate, 1)
	latest := &fakeLatestPublisher{}

	fanout := NewFanOut(postgres, latest)

	updates := make(chan domain.PriceUpdate)

	ctx := context.Background()

	done := make(chan struct{})

	go func() {
		defer close(done)
		fanout.Start(ctx, updates)
	}()

	close(updates)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("FanOut did not stop after input channel was closed")
	}
}

func TestFanOut_StopsOnContextCancel(t *testing.T) {
	postgres := make(chan domain.PriceUpdate)
	latest := &fakeLatestPublisher{}

	fanout := NewFanOut(postgres, latest)

	updates := make(chan domain.PriceUpdate, 1)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})

	go func() {
		defer close(done)
		fanout.Start(ctx, updates)
	}()

	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100,
		Timestamp: time.Now(),
	}

	updates <- update

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		got := latest.Updates()

		if len(got) == 1 {
			break
		}

		time.Sleep(time.Millisecond)
	}

	if len(latest.Updates()) != 1 {
		t.Fatal("latest publisher did not receive update before postgres block")
	}

	// FanOut теперь должен быть заблокирован на:
	//
	//     f.postgres <- update
	//
	// потому что postgres unbuffered и reader отсутствует.
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("FanOut did not stop after context cancellation")
	}
}
