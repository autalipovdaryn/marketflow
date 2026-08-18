package exchange

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type fakeExchange struct {
	name    string
	err     error
	started chan string
}

func (f *fakeExchange) Name() string { return f.name }

func (f *fakeExchange) Start(ctx context.Context, updates chan<- domain.PriceUpdate) error {
	f.started <- f.name
	return f.err
}

type blockingExchange struct{ name string }

func (f *blockingExchange) Name() string { return f.name }
func (f *blockingExchange) Start(ctx context.Context, updates chan<- domain.PriceUpdate) error {
	<-ctx.Done()
	return nil
}

func TestManagerMultipleExchanges(t *testing.T) {
	exchange1 := &fakeExchange{
		name:    "exchange1",
		started: make(chan string, 1),
	}

	exchange2 := &fakeExchange{
		name:    "exchange2",
		started: make(chan string, 1),
	}

	manager := New()
	manager.Register(exchange1)
	manager.Register(exchange2)

	updates := make(chan domain.PriceUpdate)

	go manager.Start(context.Background(), updates)

	started := make(map[string]bool)

	for range 2 {
		select {
		case name := <-exchange1.started:
			started[name] = true
		case name := <-exchange2.started:
			started[name] = true
		case <-time.After(time.Second):
			t.Fatal("timeout waiting for exchanges to start")
		}
	}

	if !started["exchange1"] {
		t.Error("exchange1 was not started")
	}

	if !started["exchange2"] {
		t.Error("exchange2 was not started")
	}
}

func TestManagerExchangeError(t *testing.T) {
	expectedErr := errors.New("connection refused")

	updates := make(chan domain.PriceUpdate)

	exchange := &fakeExchange{
		name:    "exchange1",
		err:     expectedErr,
		started: make(chan string, 1),
	}

	manager := New()
	manager.Register(exchange)
	ctx := context.Background()

	go manager.Start(ctx, updates)

	select {
	case exchangeErr := <-manager.Errors():
		if exchangeErr.ExchangeName != "exchange1" {
			t.Errorf("got exchange %q; want %q",
				exchangeErr.ExchangeName,
				"exchange1",
			)
		}

		if !errors.Is(exchangeErr.Err, expectedErr) {
			t.Errorf("got error %v; want %v",
				exchangeErr.Err,
				expectedErr,
			)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for exchange error")
	}
}

func TestManagerWaitsForExchange(t *testing.T) {
	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	manager := New()
	manager.Register(&blockingExchange{name: "exchange1"})

	done := make(chan struct{})

	go func() {
		manager.Start(ctx, updates)
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("manager.Start() returned before context cancellation")
	default:
	}

	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("manager.Start() did not return")
	}
}
