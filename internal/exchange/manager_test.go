package exchange

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeExchange struct {
	err error
}

func (f *fakeExchange) Start(ctx context.Context) error {
	return f.err
}

type blockingExchange struct{}

func (f *blockingExchange) Start(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func TestManagerExchangeError(t *testing.T) {
	expectedErr := errors.New("connection refused")

	exchange := &fakeExchange{
		err: expectedErr,
	}

	manager := New()
	manager.Register("exchange1", exchange)
	ctx := context.Background()

	go manager.Start(ctx)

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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	manager := New()
	manager.Register("exchange1", &blockingExchange{})

	done := make(chan struct{})

	go func() {
		manager.Start(ctx)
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
