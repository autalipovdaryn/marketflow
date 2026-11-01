package exchange

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type reconnectExchange struct {
	name     string
	started  chan struct{}
	attempts int
}

func (r *reconnectExchange) Name() string { return r.name }

func (r *reconnectExchange) Start(ctx context.Context, updates chan<- domain.PriceUpdate) error {
	r.attempts++

	if r.attempts == 1 {
		return errors.New("connection refused")
	}

	close(r.started)

	<-ctx.Done()
	return nil
}

func TestManagerReconnect(t *testing.T) {
	exchange1 := &reconnectExchange{
		name:    "reconnectExchange",
		started: make(chan struct{}),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	updates := make(chan domain.PriceUpdate)

	done := make(chan struct{})

	manager := New(slog.Default())
	manager.sleep = func(ctx context.Context, d time.Duration) bool { return true }
	manager.Register(exchange1)

	go func() {
		manager.Start(ctx, updates)
		close(done)
	}()

	select {
	case <-exchange1.started:
		cancel()
	case <-time.After(time.Second * 2):
		t.Fatal("exchange was not restarted")
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("manager did not stop")
	}
}

type fakeExchange struct {
	name    string
	err     error
	started chan string
}

func (f *fakeExchange) Name() string { return f.name }

func (f *fakeExchange) Start(ctx context.Context, updates chan<- domain.PriceUpdate) error {
	f.started <- f.name
	<-ctx.Done()
	return f.err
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

	manager := New(slog.Default())
	manager.Register(exchange1)
	manager.Register(exchange2)

	updates := make(chan domain.PriceUpdate)

	done := make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		manager.Start(ctx, updates)
		close(done)
	}()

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

	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("manager did not stop")
	}
}

type blockingExchange struct{ name string }

func (f *blockingExchange) Name() string { return f.name }
func (f *blockingExchange) Start(ctx context.Context, updates chan<- domain.PriceUpdate) error {
	<-ctx.Done()
	return nil
}

func TestManagerWaitsForExchange(t *testing.T) {
	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	manager := New(slog.Default())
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
