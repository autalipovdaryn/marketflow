package websocket

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestHub_Shutdown_Empty(t *testing.T) {
	hub := NewHub()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	defer cancel()

	err := hub.Shutdown(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if hub.Count() != 0 {
		t.Fatal("hub is not empty")
	}

	select {
	case <-hub.drained:
		// Hub is drained.

	default:
		t.Fatal("drained channel is not closed")
	}
}

func TestHub_RegisterAfterShutdown(t *testing.T) {
	hub := NewHub()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	if err := hub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	client := NewClient(nil)

	if hub.Register(client) {
		t.Fatal("registration must be rejected after shutdown")
	}

	if hub.Count() != 0 {
		t.Fatal("registration must be rejected after shutdown")
	}
}

func TestHub_Shutdown_Idempotent(t *testing.T) {
	hub := NewHub()

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	for range 10 {
		if err := hub.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestHub_ConcurrentShutdown(t *testing.T) {
	hub := NewHub()

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	const workers = 20

	var wg sync.WaitGroup

	errCh := make(chan error, workers)
	start := make(chan struct{})

	for range workers {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start

			errCh <- hub.Shutdown(ctx)
		}()
	}

	close(start)

	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent shutdown failed: %v", err)
		}
	}

	if got := hub.Count(); got != 0 {
		t.Fatalf("expected empty hub, got %d clients", got)
	}
}

func TestHub_UnregisterAfterShutdown(t *testing.T) {
	hub := NewHub()

	client := NewClient(nil)

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	if registered := hub.Register(client); !registered {
		t.Fatal("client not registered")
	}

	hub.Unregister(client)

	if err := hub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	hub.Unregister(client)
	hub.Unregister(client)

	if count := hub.Count(); count != 0 {
		t.Fatal("hub must be empty")
	}
}

func TestHub_Shutdown_ActiveClients(t *testing.T) {
	hub := NewHub()

	log := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	handler := NewHandler(hub, log)

	server := httptest.NewServer(handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	clients := make([]*websocket.Conn, 0, 3)

	for range 3 {
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("dial websocket: %v", err)
		}
		defer conn.Close()

		clients = append(clients, conn)
	}

	waitForHubCount(t, hub, 3)

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	if err := hub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	for i, conn := range clients {
		if err := conn.SetReadDeadline(
			time.Now().Add(time.Second),
		); err != nil {
			t.Fatalf("client %d: set read deadline: %v", i, err)
		}

		_, _, err := conn.ReadMessage()

		if err == nil {
			t.Fatalf("client %d: expected connection closure", i)
		}

		var netErr net.Error

		if errors.As(err, &netErr) && netErr.Timeout() {
			t.Fatalf("client %d: connection was not closed by server: %v", i, err)
		}
	}

	if got := hub.Count(); got != 0 {
		t.Fatalf("expected empty hub, got %d clients", got)
	}
}

func TestHub_Shutdown_ContextTimeout(t *testing.T) {
	hub := NewHub()

	clientCh := make(chan *Client, 1)
	release := make(chan struct{})

	upgrader := websocket.Upgrader{}

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()

			client := NewClient(conn)

			if !hub.Register(client) {
				return
			}
			defer hub.Unregister(client)

			clientCh <- client

			// Prevent automatic cleanup until the test finishes.
			<-release
		}),
	)
	defer server.Close()
	defer close(release)

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	client := waitForClient(t, clientCh)

	if got := hub.Count(); got != 1 {
		t.Fatalf("expected 1 client, got %d", got)
	}

	// First shutdown must time out because the client
	// remains registered in the Hub.
	ctx, cancel := context.WithTimeout(
		t.Context(),
		100*time.Millisecond,
	)
	defer cancel()

	err = hub.Shutdown(ctx)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}

	// The connection must already be closed.
	if err := conn.SetReadDeadline(
		time.Now().Add(time.Second),
	); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}

	_, _, err = conn.ReadMessage()
	if err == nil {
		t.Fatal("expected connection closure")
	}

	var netErr net.Error

	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("connection was not closed by server: %v", err)
	}

	// The client must remain registered.
	if got := hub.Count(); got != 1 {
		t.Fatalf("expected 1 registered client, got %d", got)
	}

	// The drained channel must remain open.
	select {
	case <-hub.drained:
		t.Fatal("drained closed before client removal")
	default:
	}

	// New registrations must remain prohibited.
	if hub.Register(NewClient(nil)) {
		t.Fatal("registration must be rejected during shutdown")
	}

	// Complete the client lifecycle manually.
	hub.Unregister(client)

	// Duplicate unregister must be safe.
	hub.Unregister(client)

	// Retry shutdown with a fresh context.
	retryCtx, retryCancel := context.WithTimeout(
		t.Context(),
		time.Second,
	)
	defer retryCancel()

	if err := hub.Shutdown(retryCtx); err != nil {
		t.Fatalf("second shutdown failed: %v", err)
	}

	if got := hub.Count(); got != 0 {
		t.Fatalf("expected empty hub, got %d clients", got)
	}

	select {
	case <-hub.drained:
	default:
		t.Fatal("drained channel is not closed")
	}
}

func TestHub_ConcurrentRegisterAndShutdown(t *testing.T) {
	const workers = 20

	hub := NewHub()

	log := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	handler := NewHandler(hub, log)

	handlerDone := make(chan struct{}, workers+1)

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				handlerDone <- struct{}{}
			}()

			handler.ServeHTTP(w, r)
		}),
	)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	// Establish one active connection before shutdown.
	initialConn, _, err := websocket.DefaultDialer.DialContext(
		ctx,
		wsURL,
		nil,
	)
	if err != nil {
		t.Fatalf("dial initial websocket: %v", err)
	}
	defer initialConn.Close()

	waitForHubCount(t, hub, 1)

	start := make(chan struct{})
	errCh := make(chan error, workers)
	shutdownErrCh := make(chan error, 1)

	// Verify that the server closes a connection.
	checkConnectionClosed := func(conn *websocket.Conn) error {
		if err := conn.SetReadDeadline(
			time.Now().Add(2 * time.Second),
		); err != nil {
			return fmt.Errorf("set read deadline: %w", err)
		}

		_, _, err := conn.ReadMessage()

		if err == nil {
			return errors.New("expected connection closure")
		}

		var netErr net.Error

		if errors.As(err, &netErr) && netErr.Timeout() {
			return fmt.Errorf(
				"connection was not closed by server: %w",
				err,
			)
		}

		return nil
	}

	// Start concurrent WebSocket connections.
	for i := range workers {
		go func(id int) {
			<-start

			conn, _, err := websocket.DefaultDialer.DialContext(
				ctx,
				wsURL,
				nil,
			)
			if err != nil {
				errCh <- fmt.Errorf(
					"client %d: dial websocket: %w",
					id,
					err,
				)
				return
			}
			defer conn.Close()

			if err := checkConnectionClosed(conn); err != nil {
				errCh <- fmt.Errorf(
					"client %d: %w",
					id,
					err,
				)
				return
			}

			errCh <- nil
		}(i)
	}

	// Start shutdown concurrently with registrations.
	go func() {
		<-start

		shutdownErrCh <- hub.Shutdown(ctx)
	}()

	// Release all goroutines.
	close(start)

	// Wait for shutdown to complete.
	select {
	case err := <-shutdownErrCh:
		if err != nil {
			t.Fatalf("shutdown failed: %v", err)
		}

	case <-ctx.Done():
		t.Fatalf("timeout waiting for shutdown: %v", ctx.Err())
	}

	// Shutdown must wait until the Hub is empty.
	if got := hub.Count(); got != 0 {
		t.Fatalf("expected empty hub, got %d clients", got)
	}

	// Verify the initial connection was closed.
	if err := checkConnectionClosed(initialConn); err != nil {
		t.Fatalf("initial client: %v", err)
	}

	// Verify every concurrent connection.
	for range workers {
		select {
		case err := <-errCh:
			if err != nil {
				t.Error(err)
			}

		case <-ctx.Done():
			t.Fatalf("timeout waiting for clients: %v", ctx.Err())
		}
	}

	// Wait for every HTTP Handler to finish.
	for range workers + 1 {
		select {
		case <-handlerDone:

		case <-ctx.Done():
			t.Fatalf("timeout waiting for handlers: %v", ctx.Err())
		}
	}

	// No clients may remain registered.
	if got := hub.Count(); got != 0 {
		t.Fatalf("expected empty hub, got %d clients", got)
	}

	// The Hub must reject new registrations.
	if hub.Register(NewClient(nil)) {
		t.Fatal("registration must be rejected after shutdown")
	}

	// The drained channel must be closed.
	select {
	case <-hub.drained:
	default:
		t.Fatal("drained channel is not closed")
	}
}

func TestHub_InitialCount(t *testing.T) {
	hub := NewHub()

	if count := hub.Count(); count != 0 {
		t.Fatalf("got count: %d; want: %d", count, 0)
	}
}

func TestHub_Register(t *testing.T) {
	hub := NewHub()

	client1 := &Client{}
	client2 := &Client{}

	hub.Register(client1)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}

	hub.Register(client2)

	if count := hub.Count(); count != 2 {
		t.Fatalf("got count: %d; want: %d", count, 2)
	}
}

func TestHub_Unregister(t *testing.T) {
	hub := NewHub()

	client1 := &Client{}
	client2 := &Client{}

	hub.Register(client1)
	hub.Register(client2)

	if count := hub.Count(); count != 2 {
		t.Fatalf("got count: %d; want: %d", count, 2)
	}

	hub.Unregister(client1)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}

	hub.Unregister(client2)

	if count := hub.Count(); count != 0 {
		t.Fatalf("got count: %d; want: %d", count, 0)
	}
}

func TestHub_DuplicateRegister(t *testing.T) {
	hub := NewHub()

	client := &Client{}

	hub.Register(client)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}

	hub.Register(client)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}
}

func TestHub_DuplicateUnregister(t *testing.T) {
	hub := NewHub()

	client1 := &Client{}
	client2 := &Client{}

	hub.Register(client1)
	hub.Register(client2)

	if count := hub.Count(); count != 2 {
		t.Fatalf("got count: %d; want: %d", count, 2)
	}

	hub.Unregister(client1)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}

	hub.Unregister(client1)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}
}

func TestHub_ConcurrentRegister(t *testing.T) {
	hub := NewHub()
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 10 {
			client := &Client{}
			hub.Register(client)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 10 {
			client := &Client{}
			hub.Register(client)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 10 {
			hub.Count()
		}
	}()

	wg.Wait()

	if count := hub.Count(); count != 20 {
		t.Fatalf("got count: %d; want: %d", count, 20)
	}
}

func TestHub_ConcurrentUnregister(t *testing.T) {
	hub := NewHub()

	wg := sync.WaitGroup{}

	clients := make([]*Client, 20)

	for i := range clients {
		clients[i] = &Client{}
		hub.Register(clients[i])
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, client := range clients[:10] {
			hub.Unregister(client)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, client := range clients[10:] {
			hub.Unregister(client)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 10 {
			hub.Count()
		}
	}()

	wg.Wait()

	if count := hub.Count(); count != 0 {
		t.Fatalf("got count: %d; want: %d", count, 0)
	}
}

func TestHub_ConcurrentAccess(t *testing.T) {
	hub := NewHub()

	var wg sync.WaitGroup

	for range 3 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for range 100 {
				client := &Client{}

				hub.Register(client)
				hub.Count()
				hub.Unregister(client)
			}
		}()
	}

	wg.Wait()

	if count := hub.Count(); count != 0 {
		t.Fatalf("got count: %d; want: %d", count, 0)
	}
}
