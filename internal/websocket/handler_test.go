package websocket

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func waitForHubCount(t *testing.T, hub *Hub, want int) {
	t.Helper()

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		if hub.Count() == want {
			return
		}

		time.Sleep(time.Millisecond)
	}

	t.Fatalf(
		"timeout waiting for hub count: got %d, want %d",
		hub.Count(),
		want,
	)
}

func TestHandler_Upgrade(t *testing.T) {
	hub := NewHub()

	log := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	handler := NewHandler(hub, log)

	server := httptest.NewServer(handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf(
			"got status %d, want %d",
			resp.StatusCode,
			http.StatusSwitchingProtocols,
		)
	}
}

func TestHandler_RegisterClient(t *testing.T) {
	hub := NewHub()

	log := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	handler := NewHandler(hub, log)

	server := httptest.NewServer(handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	waitForHubCount(t, hub, 1)
}

func TestHandler_UnregisterClient(t *testing.T) {
	hub := NewHub()

	log := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	handler := NewHandler(hub, log)

	server := httptest.NewServer(handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	waitForHubCount(t, hub, 1)

	conn.Close()

	waitForHubCount(t, hub, 0)
}

func TestHandler_InvalidUpgrade(t *testing.T) {
	hub := NewHub()

	log := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	handler := NewHandler(hub, log)

	server := httptest.NewServer(handler)
	defer server.Close()

	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}
	}()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("got: %v; want: %v", resp.StatusCode, http.StatusBadRequest)
	}
	waitForHubCount(t, hub, 0)
}

func TestHandler_MultipleClients(t *testing.T) {
	clients := make([]*websocket.Conn, 0, 3)

	hub := NewHub()

	log := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	handler := NewHandler(hub, log)

	server := httptest.NewServer(handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	for range 3 {
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()

		clients = append(clients, conn)
	}

	waitForHubCount(t, hub, 3)

	clients[0].Close()

	waitForHubCount(t, hub, 2)

	clients[1].Close()
	clients[2].Close()

	waitForHubCount(t, hub, 0)
}

func getTestClient(t *testing.T, hub *Hub) *Client {
	t.Helper()

	hub.mu.RLock()
	defer hub.mu.RUnlock()

	if len(hub.clients) != 1 {
		t.Fatalf("expected one client, got %d", len(hub.clients))
	}

	for client := range hub.clients {
		return client
	}

	return nil
}

func TestHandler_PumpLifecycle(t *testing.T) {
	t.Run("ReadPumpStopsFirst", func(t *testing.T) {
		hub := NewHub()

		log := slog.New(
			slog.NewTextHandler(io.Discard, nil),
		)

		handler := NewHandler(hub, log)

		done := make(chan struct{})

		server := httptest.NewServer(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)

				handler.ServeHTTP(w, r)
			}),
		)
		defer server.Close()

		wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()

		waitForHubCount(t, hub, 1)

		if err := conn.Close(); err != nil {
			t.Fatalf("close connection: %v", err)
		}

		select {
		case <-done:
			// Handler completed.

		case <-time.After(time.Second):
			t.Fatal("handler did not stop")
		}

		if got := hub.Count(); got != 0 {
			t.Fatalf("expected empty hub, got %d clients", got)
		}
	})

	t.Run("WritePumpStopsFirst", func(t *testing.T) {
		hub := NewHub()

		log := slog.New(
			slog.NewTextHandler(io.Discard, nil),
		)

		handler := NewHandler(hub, log)

		done := make(chan struct{})

		server := httptest.NewServer(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)

				handler.ServeHTTP(w, r)
			}),
		)
		defer server.Close()

		wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()

		waitForHubCount(t, hub, 1)

		client := getTestClient(t, hub)

		close(client.send)

		select {
		case <-done:
			// Handler completed.

		case <-time.After(time.Second):
			t.Fatal("handler did not stop")
		}

		if got := hub.Count(); got != 0 {
			t.Fatalf("expected empty hub, got %d clients", got)
		}
	})
}

func TestHandler_Heartbeat(t *testing.T) {
	tests := []struct {
		name     string
		withPong bool
	}{
		{
			name:     "WithPong",
			withPong: true,
		},
		{
			name:     "WithoutPong",
			withPong: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hub := NewHub()

			log := slog.New(
				slog.NewTextHandler(io.Discard, nil),
			)

			handler := NewHandler(hub, log)

			handler.pongWait = 500 * time.Millisecond
			handler.pingPeriod = 100 * time.Millisecond
			handler.writeWait = time.Second

			done := make(chan struct{})

			server := httptest.NewServer(
				http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					defer close(done)

					handler.ServeHTTP(w, r)
				}),
			)
			defer server.Close()

			wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

			started := time.Now()

			conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
			if err != nil {
				t.Fatalf("dial websocket: %v", err)
			}
			defer conn.Close()

			waitForHubCount(t, hub, 1)

			pingCh := make(chan time.Time, 1)

			defaultPingHandler := conn.PingHandler()

			conn.SetPingHandler(func(appData string) error {
				if tt.withPong {
					if err := defaultPingHandler(appData); err != nil {
						return err
					}
				}

				select {
				case pingCh <- time.Now():
				default:
				}

				return nil
			})

			if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
				t.Fatalf("set read deadline: %v", err)
			}

			readerDone := make(chan struct{})

			var readErr error

			go func() {
				defer close(readerDone)

				for {
					_, _, err := conn.ReadMessage()
					if err != nil {
						readErr = err
						return
					}
				}
			}()

			defer func() {
				conn.Close()
				<-readerDone
			}()

			// Make sure the server actually sends Ping.
			var firstPing time.Time

			select {
			case firstPing = <-pingCh:

			case <-done:
				t.Fatal("handler stopped before first ping")

			case <-readerDone:
				t.Fatalf("reader stopped before first ping: %v", readErr)

			case <-time.After(time.Second):
				t.Fatal("timeout waiting for first ping")
			}

			if tt.withPong {
				// Receive Ping messages for longer than
				// the initial pongWait interval.
				lastPing := firstPing

				timer := time.NewTimer(2 * time.Second)
				defer timer.Stop()

				for lastPing.Sub(firstPing) <= handler.pongWait {
					select {
					case lastPing = <-pingCh:

					case <-done:
						t.Fatal("handler stopped despite pong responses")

					case <-readerDone:
						t.Fatalf("reader stopped unexpectedly: %v", readErr)

					case <-timer.C:
						t.Fatal("heartbeat did not keep connection alive")
					}
				}

				if got := hub.Count(); got != 1 {
					t.Fatalf("expected 1 active client, got %d", got)
				}

				// Explicitly disconnect after successful heartbeat.
				if err := conn.Close(); err != nil {
					t.Fatalf("close connection: %v", err)
				}
			}

			// WithPong: Handler stops after explicit disconnect.
			// WithoutPong: Handler stops after read timeout.
			select {
			case <-done:

			case <-time.After(2 * time.Second):
				t.Fatal("handler did not stop")
			}

			if !tt.withPong {
				if time.Since(started) < handler.pongWait {
					t.Fatal("handler stopped before read deadline")
				}
			}

			if got := hub.Count(); got != 0 {
				t.Fatalf("expected empty hub, got %d clients", got)
			}
		})
	}
}
