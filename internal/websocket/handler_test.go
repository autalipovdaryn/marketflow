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

// Тест	Что проверяем
// TestHandler_Upgrade	Успешное установление WS-соединения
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

// TestHandler_RegisterClient	Count() == 1 после подключения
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

// TestHandler_UnregisterClient	Count() == 0 после отключения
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

// TestHandler_InvalidUpgrade	Неудачный Upgrade не регистрирует клиента
func TestHandler_InvalidUpgrade(t *testing.T) {
	hub := NewHub()

	log := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	handler := NewHandler(hub, log)

	server := httptest.NewServer(handler)
	defer server.Close()

	resp, err := http.Get(server.URL)
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}
	}()

	if err != nil {
		t.Fatal(err)
	}

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("got: %v; want: %v", resp.StatusCode, http.StatusBadRequest)
	}
	waitForHubCount(t, hub, 0)
}

// TestHandler_MultipleClients	Работа с несколькими подключениями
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
