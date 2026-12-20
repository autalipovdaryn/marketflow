package http

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/websocket"

	ws "github.com/gorilla/websocket"
)

func waitForHubCount(t *testing.T, hub *websocket.Hub, want int) {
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

func testLogger() *slog.Logger {
	return slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)
}

func TestServer_WebSocketRoute(t *testing.T) {
	log := testLogger()
	wsHandler := http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		},
	)

	store := &fakeStore{}
	stats := &fakePriceStats{}
	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, log)

	server := NewServer(wsHandler, handler, ":8080")

	testServer := httptest.NewServer(server.srv.Handler)
	defer testServer.Close()

	resp, err := http.Get(
		testServer.URL + "/api/v1/ws",
	)
	if err != nil {
		t.Fatalf("failed to send request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf(
			"got status %d, want %d",
			resp.StatusCode,
			http.StatusNoContent,
		)
	}
}

// TestServer_WebSocketUpgrade	Реальное WebSocket-подключение через Router
func TestServer_WebSocketUpgrade(t *testing.T) {
	log := testLogger()

	wsHub := websocket.NewHub()

	wsHandler := websocket.NewHandler(wsHub, log)

	store := &fakeStore{}
	stats := &fakePriceStats{}
	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, log)

	server := NewServer(wsHandler, handler, ":8080")

	testServer := httptest.NewServer(server.srv.Handler)
	defer testServer.Close()

	wsURL := "ws" + strings.TrimPrefix(testServer.URL, "http") + "/api/v1/ws"

	conn, resp, err := ws.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf(
			"got status %d, want %d",
			resp.StatusCode,
			http.StatusSwitchingProtocols,
		)
	}

	waitForHubCount(t, wsHub, 1)

	if err := conn.Close(); err != nil {
		t.Fatalf("close connection: %v", err)
	}

	waitForHubCount(t, wsHub, 0)
}

// TestServer_WebSocketInvalidUpgrade	Обычный GET без Upgrade возвращает 400
func TestServer_WebSocketInvalidUpgrade(t *testing.T) {
	log := testLogger()

	wsHub := websocket.NewHub()

	wsHandler := websocket.NewHandler(wsHub, log)

	store := &fakeStore{}
	stats := &fakePriceStats{}
	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, log)

	server := NewServer(wsHandler, handler, ":8080")

	testServer := httptest.NewServer(server.srv.Handler)
	defer testServer.Close()

	resp, err := http.Get(
		testServer.URL + "/api/v1/ws",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf(
			"got status %d, want %d",
			resp.StatusCode,
			http.StatusBadRequest,
		)
	}

	if got := wsHub.Count(); got != 0 {
		t.Fatalf("expected empty hub, got %d clients", got)
	}
}

// TestServer_WebSocketMethodNotAllowed	POST возвращает 405
func TestServer_WebSocketMethodNotAllowed(t *testing.T) {
	log := testLogger()
	wsHub := websocket.NewHub()
	wsHandler := websocket.NewHandler(wsHub, log)

	store := &fakeStore{}
	stats := &fakePriceStats{}
	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, log)

	server := NewServer(wsHandler, handler, ":8080")

	testServer := httptest.NewServer(server.srv.Handler)
	defer testServer.Close()

	resp, err := http.Post(
		testServer.URL+"/api/v1/ws",
		"application/json",
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf(
			"got status %d, want %d",
			resp.StatusCode,
			http.StatusMethodNotAllowed,
		)
	}
}

func TestServer(t *testing.T) {
	store := &fakeStore{
		update: domain.PriceUpdate{
			Pair:     "BTCUSDT",
			Exchange: "exchange1",
			Price:    100000,
		},
		exists: true,
	}

	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, slog.Default())

	wsHandler := http.NotFoundHandler()

	server := NewServer(wsHandler, handler, ":8080")

	testServer := httptest.NewServer(server.srv.Handler)
	defer testServer.Close()

	resp, err := http.Get(
		testServer.URL + "/api/v1/prices/exchange1/BTCUSDT",
	)
	if err != nil {
		t.Fatalf("failed to send request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf(
			"got status %d; want %d",
			resp.StatusCode,
			http.StatusOK,
		)
	}

	if contentType := resp.Header.Get("Content-Type"); contentType != "application/json" {
		t.Errorf(
			"got Content-Type %q; want %q",
			contentType,
			"application/json",
		)
	}

	var got domain.PriceUpdate

	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if got != store.update {
		t.Errorf("got %v; want %v", got, store.update)
	}
}

func TestServer_MethodNotAllowed(t *testing.T) {
	store := &fakeStore{
		exists: true,
	}

	stats := &fakePriceStats{}
	history := &fakeHistoryProvider{}

	handler := New(store, stats, history, slog.Default())
	wsHandler := http.NotFoundHandler()

	server := NewServer(wsHandler, handler, ":8080")

	req := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/prices/exchange1/BTCUSDT",
		nil,
	)

	rec := httptest.NewRecorder()

	server.srv.Handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf(
			"got status %d; want %d",
			rec.Code,
			http.StatusMethodNotAllowed,
		)
	}
}
