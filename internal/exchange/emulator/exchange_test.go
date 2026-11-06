package emulator

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

func TestEmulator_LowRateStillGenerates(t *testing.T) {
	emulator := New(
		"exchange1",
		[]domain.Pair{"BTCUSDT"},
		50,
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	updates := make(chan domain.PriceUpdate)
	emulatorErr := make(chan error, 1)

	go func() {
		emulatorErr <- emulator.Start(ctx, updates)
	}()

	select {
	case update := <-updates:
		if update.Pair != "BTCUSDT" {
			t.Fatalf(
				"got pair %s; want BTCUSDT",
				update.Pair,
			)
		}

		if update.Exchange != "exchange1" {
			t.Fatalf(
				"got exchange %s; want exchange1",
				update.Exchange,
			)
		}

		if update.Price <= 0 {
			t.Fatalf(
				"got price %f; want greater than zero",
				update.Price,
			)
		}

	case <-time.After(200 * time.Millisecond):
		t.Fatal("emulator did not generate update at low rate")
	}

	cancel()

	select {
	case err := <-emulatorErr:
		if err != nil {
			t.Fatalf(
				"emulator returned error: %v",
				err,
			)
		}

	case <-time.After(time.Second):
		t.Fatal("emulator did not stop")
	}
}

func TestEmulator_GeneratedInitiallyZero(t *testing.T) {
	name := "exchange1"
	emulator := New(name, []domain.Pair{"BTCUSDT"}, 100)

	if got := emulator.GeneratedTotal(); got != 0 {
		t.Errorf("got generated: %d; want: 0", got)
	}
}

func TestEmulator_GeneratedIncrementsAfterSend(t *testing.T) {
	name := "exchange1"
	emulator := New(name, []domain.Pair{"BTCUSDT"}, 100)
	emulatorCtx, emulatorStop := context.WithCancel(context.Background())
	defer emulatorStop()

	updates := make(chan domain.PriceUpdate)
	emulatorErr := make(chan error, 1)

	go func() {
		emulatorErr <- emulator.Start(emulatorCtx, updates)
	}()

	const wantGenerated uint64 = 3

	for i := uint64(0); i < wantGenerated; i++ {
		select {
		case <-updates:
		case <-time.After(time.Second):
			t.Fatal("emulator did not send update")
		}
	}

	emulatorStop()

	select {
	case err := <-emulatorErr:
		if err != nil {
			t.Fatalf("emulator returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("emulator did not stop")
	}

	if got := emulator.GeneratedTotal(); got != wantGenerated {
		t.Errorf("got generated: %d; want: %d", got, wantGenerated)
	}
}

func TestEmulator_GeneratedDoesNotIncrementWhenSendBlocked(t *testing.T) {
	name := "exchange1"
	emulator := New(name, []domain.Pair{"BTCUSDT"}, 1000)
	emulatorCtx, emulatorStop := context.WithCancel(context.Background())
	defer emulatorStop()

	updates := make(chan domain.PriceUpdate)
	emulatorErr := make(chan error, 1)

	var wantGenerated uint64 = 0

	go func() {
		emulatorErr <- emulator.Start(emulatorCtx, updates)
	}()

	time.Sleep(20 * time.Millisecond)

	emulatorStop()

	select {
	case err := <-emulatorErr:
		if err != nil {
			t.Fatalf("emulator returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("emulator did not stop")
	}

	gotGenerated := emulator.GeneratedTotal()

	if gotGenerated != wantGenerated {
		t.Errorf("got generated: %d; want: %d", gotGenerated, wantGenerated)
	}
}

func TestEmulator_GeneratedConcurrentRead(t *testing.T) {
	name := "exchange1"
	emulator := New(name, []domain.Pair{"BTCUSDT"}, 10000)
	emulatorCtx, emulatorStop := context.WithCancel(context.Background())
	defer emulatorStop()

	updates := make(chan domain.PriceUpdate)
	emulatorErr := make(chan error, 1)

	go func() {
		emulatorErr <- emulator.Start(emulatorCtx, updates)
	}()

	readerDone := make(chan struct{})

	readerErr := make(chan error, 1)

	go func() {
		defer close(readerDone)

		for i := 0; i < 100; i++ {
			select {
			case <-updates:
			case <-time.After(time.Second):
				readerErr <- errors.New("emulator did not send enough updates")
				return
			}
		}
		readerErr <- nil
	}()

	readCtx, stopRead := context.WithCancel(context.Background())
	defer stopRead()
	generatedReaderDone := make(chan struct{})

	go func() {
		defer close(generatedReaderDone)
		for {
			select {
			case <-readCtx.Done():
				return
			default:
				_ = emulator.GeneratedTotal()
			}
		}
	}()

	<-readerDone

	stopRead()

	<-generatedReaderDone

	if err := <-readerErr; err != nil {
		t.Fatal(err)
	}

	emulatorStop()

	select {
	case err := <-emulatorErr:
		if err != nil {
			t.Fatalf("emulator returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("emulator did not stop")
	}

	if got := emulator.GeneratedTotal(); got < 100 {
		t.Errorf("got generated: %d; want at least: 100", got)
	}
}

func TestEmulator_Name(t *testing.T) {
	name := "exchange1"
	emulator := New(name, []domain.Pair{"BTCUSDT"}, 100)

	got := emulator.Name()

	if got != name {
		t.Errorf("got: %s; want: %s", got, name)
	}
}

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
			t.Fatalf("got error: %v; want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("emulator did not stop by context")
	}
}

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
