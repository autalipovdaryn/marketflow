package emulator

import (
	"context"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

// TestEmulator_Name
func TestEmulator_Name(t *testing.T) {
	name := "exchange1"
	emulator := New(name, []domain.Pair{"BTCUSDT"}, 100)

	got := emulator.Name()

	if got != name {
		t.Errorf("got: %s; want: %s", got, name)
	}
}

// TestEmulator_GeneratesUpdates
func TestEmulator_GeneratesUpdates(t *testing.T) {
	name := "exchange1"
	emulator := New(name, []domain.Pair{"BTCUSDT"}, 100)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	updates := make(chan domain.PriceUpdate)
	emulatorErr := make(chan error, 1)

	go func() {
		emulatorErr <- emulator.Start(ctx, updates)
	}()

	select {
	case err := <-emulatorErr:
		if err != nil {
			t.Fatalf("got error: %v; want: nil", err)
		}
	case update, ok := <-updates:
		if !ok {
			return
		}
		if update.Exchange != domain.Exchange(name) {
			t.Errorf("got exchange: %s; want: %s", update.Exchange, name)
		}
		if update.Price <= 0 {
			t.Errorf("got price: %v; want: %s", update.Price, "price>0")
		}

		if update.Pair != "BTCUSDT" {
			t.Errorf("got price: %v; want: %s", update.Pair, "BTCUSDT")
		}

		if update.Timestamp.IsZero() {
			t.Error("timestamp is zero")
		}

	case <-time.After(time.Second * 2):
		t.Fatal("emulator did not send a update")

	}
}

// TestEmulator_UsesConfiguredPairs
func TestEmulator_UsesConfiguredPairs(t *testing.T) {
	name := "exchange1"
	emulator := New(name, []domain.Pair{"BTCUSDT", "DOGEUSDT"}, 100)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	updates := make(chan domain.PriceUpdate)
	emulatorErr := make(chan error, 1)

	go func() {
		emulatorErr <- emulator.Start(ctx, updates)
	}()

	select {
	case err := <-emulatorErr:
		if err != nil {
			t.Fatalf("got error: %v; want: nil", err)
		}
	case update, ok := <-updates:
		if !ok {
			return
		}
		if update.Exchange != domain.Exchange(name) {
			t.Errorf("got exchange: %s; want: %s", update.Exchange, name)
		}

		if update.Pair != "BTCUSDT" {
			t.Errorf("got pair: %s; want: %s", update.Pair, "BTCUSDT")
		}

	case <-time.After(time.Second * 2):
		t.Fatal("emulator did not send a update")

	}

	select {
	case err := <-emulatorErr:
		if err != nil {
			t.Fatalf("got error: %v; want: nil", err)
		}
	case update, ok := <-updates:
		if !ok {
			return
		}
		if update.Exchange != domain.Exchange(name) {
			t.Errorf("got exchange: %s; want: %s", update.Exchange, name)
		}

		if update.Pair != "DOGEUSDT" {
			t.Errorf("got pair: %s; want: %s", update.Pair, "DOGEUSDT")
		}

	case <-time.After(time.Second * 2):
		t.Fatal("emulator did not send a update")

	}
}

// TestEmulator_StopsOnContextCancel
func TestEmulator_StopsOnContextCancel(t *testing.T) {
	name := "exchange1"
	emulator := New(name, []domain.Pair{"BTCUSDT", "DOGEUSDT"}, 100)

	ctx, cancel := context.WithCancel(context.Background())

	updates := make(chan domain.PriceUpdate)
	emulatorErr := make(chan error, 1)
	done := make(chan struct{})

	go func() {
		defer close(done)
		emulatorErr <- emulator.Start(ctx, updates)
	}()

	cancel()

	select {
	case err := <-emulatorErr:
		if err != nil {
			t.Fatalf("got error: %v; want: nil", err)
		}
	case <-done:

	case <-time.After(time.Second):
		t.Fatal("emulator did not stop by context")

	}
}

// TestEmulator_InvalidRate
func TestEmulator_InvalidRate(t *testing.T) {
	name := "exchange1"
	emulator := New(name, []domain.Pair{"BTCUSDT", "DOGEUSDT"}, 0)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	updates := make(chan domain.PriceUpdate)
	emulatorErr := make(chan error, 1)

	go func() {
		emulatorErr <- emulator.Start(ctx, updates)
	}()

	select {
	case err := <-emulatorErr:
		if err == nil {
			t.Error("got error: nil; want: invalid rate")
		}

	case <-time.After(time.Second):
		t.Fatal("emulator did not return error")

	}
}

// TestEmulator_EmptyPairs
func TestEmulator_EmptyPairs(t *testing.T) {
	name := "exchange1"
	emulator := New(name, []domain.Pair{}, 100)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	updates := make(chan domain.PriceUpdate)
	emulatorErr := make(chan error, 1)

	go func() {
		emulatorErr <- emulator.Start(ctx, updates)
	}()

	select {
	case err := <-emulatorErr:
		if err == nil {
			t.Error("got error: nil; want: empty pairs")
		}

	case <-time.After(time.Second):
		t.Fatal("emulator did not return error")
	}
}
