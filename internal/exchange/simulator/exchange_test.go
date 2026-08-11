package simulator

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

func TestStartConnectionError(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	closeAddr := listener.Addr().String()

	listener.Close()

	exchange := New("exchange1", closeAddr, slog.Default())

	updates := make(chan domain.PriceUpdate)

	ctx := context.Background()

	errCh := make(chan error, 1)

	go func() {
		errCh <- exchange.Start(ctx, updates)
	}()

	select {
	case err = <-errCh:
		if err == nil {
			t.Fatal("exchange.Start() did not returned error")
		}

		var netErr *net.OpError
		if !errors.As(err, &netErr) {
			t.Fatalf("got error type %T; want wrapped *net.OpError", err)
		}

	case <-time.After(time.Second):
		t.Fatal("exchange.Start() did not return error")
	}

}

func TestGracefulShutdown(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	exchange := New("exchange1", listener.Addr().String(), slog.Default())

	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)

	go func() {
		done <- exchange.Start(ctx, updates)
	}()

	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	cancel()

	select {
	case err = <-done:
		if err != nil {
			t.Fatalf("exchange.Start() returned error: %v", err)
		}

	case <-time.After(time.Second):
		t.Fatal("exchange.Start() did not stop after context cancellation")
	}
}

func TestGetMessageFromConn(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	exchange := New("exchange1", listener.Addr().String(), slog.Default())

	updates := make(chan domain.PriceUpdate)

	ctx := context.Background()

	errCh := make(chan error, 1)

	go func() {
		errCh <- exchange.Start(ctx, updates)
	}()

	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	timeUnixMilli := time.Now().UnixMilli()

	msg := message{
		Symbol:    "BTCUSDT",
		Price:     101000,
		Timestamp: timeUnixMilli,
	}
	b, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}

	_, err = conn.Write(append(b, '\n'))
	if err != nil {
		t.Fatal(err)
	}

	select {
	case err = <-errCh:
		if err != nil {
			t.Fatalf("exchange.Start() returned error: %v", err)
		}
		t.Fatal("exchange.Start() returned unexpectedly")
	case update := <-updates:
		if update.Pair != domain.Pair(msg.Symbol) {
			t.Errorf("got pair %v; want %v", update.Pair, msg.Symbol)
		}

		if update.Exchange != "exchange1" {
			t.Errorf("got exchange %v; want %v", update.Exchange, "exchange1")
		}

		if update.Price != msg.Price {
			t.Errorf("got Price %v; want %v", update.Price, msg.Price)
		}

		if update.Timestamp != time.UnixMilli(timeUnixMilli) {
			t.Errorf("got time %v; want %v", update.Timestamp, time.UnixMilli(timeUnixMilli))
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for price update")

	}
}
