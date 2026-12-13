package websocket

import (
	"context"
	"errors"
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

type TestHandler struct {
	log      *slog.Logger
	upgrader websocket.Upgrader
	errCh    chan error

	pongWait       time.Duration
	maxMessageSize int64
}

func (h *TestHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.log.Error("websocket upgrade failed", "error", err)
		return
	}
	defer conn.Close()

	client := NewClient(conn)

	h.errCh <- client.ReadPump(h.pongWait, h.maxMessageSize)
}

type testWriteHandler struct {
	log *slog.Logger

	upgrader websocket.Upgrader

	clientCh chan *Client
	errCh    chan error

	ctx        context.Context
	pingPeriod time.Duration
	writeWait  time.Duration
}

func (h *testWriteHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.log.Error("websocket upgrade failed", "error", err)
		return
	}
	defer conn.Close()

	client := NewClient(conn)

	h.clientCh <- client
	h.errCh <- client.WritePump(h.ctx, h.pingPeriod, h.writeWait)
}

func waitForClient(t *testing.T, clientCh <-chan *Client) *Client {
	t.Helper()

	select {
	case client := <-clientCh:
		return client

	case <-time.After(time.Second):
		t.Fatal("timeout waiting for websocket client")
		return nil
	}
}

func waitForPumpError(t *testing.T, errCh <-chan error) error {
	t.Helper()

	select {
	case err := <-errCh:
		return err

	case <-time.After(time.Second):
		t.Fatal("timeout waiting for pump to stop")
		return nil
	}
}

func TestClient_WritePump_SendMessage(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler := testWriteHandler{
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		upgrader: websocket.Upgrader{},

		clientCh: make(chan *Client, 1),
		errCh:    make(chan error, 1),

		ctx:        ctx,
		pingPeriod: 10 * time.Second,
		writeWait:  time.Second,
	}

	server := httptest.NewServer(&handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	client := waitForClient(t, handler.clientCh)

	msg := "hello"

	client.send <- []byte(msg)

	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	messageType, message, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}

	if string(message) != msg {
		t.Fatalf("got: %v; want: %v", string(message), msg)
	}

	if messageType != websocket.TextMessage {
		t.Fatalf("got: %v; want: %v", messageType, websocket.TextMessage)
	}

	cancel()

	err = waitForPumpError(t, handler.errCh)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestClient_WritePump_SendPing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler := testWriteHandler{
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		upgrader: websocket.Upgrader{},

		clientCh: make(chan *Client, 1),
		errCh:    make(chan error, 1),

		ctx:        ctx,
		pingPeriod: 100 * time.Millisecond,
		writeWait:  time.Second,
	}

	server := httptest.NewServer(&handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	pingCh := make(chan struct{}, 1)

	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	conn.SetPingHandler(func(appData string) error {
		select {
		case pingCh <- struct{}{}:
		default:
		}
		return nil
	})

	wg := sync.WaitGroup{}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				return
			}
		}
	}()

	defer func() {
		conn.Close()
		wg.Wait()
	}()

	for range 2 {
		select {
		case <-pingCh:
		case <-time.After(time.Second):
			t.Fatal("write pump do not send ping")
		}
	}

	cancel()

	err = waitForPumpError(t, handler.errCh)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestClient_WritePump_ContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler := testWriteHandler{
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		upgrader: websocket.Upgrader{},

		clientCh: make(chan *Client, 1),
		errCh:    make(chan error, 1),

		ctx:        ctx,
		pingPeriod: 10 * time.Second,
		writeWait:  time.Second,
	}

	server := httptest.NewServer(&handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	waitForClient(t, handler.clientCh)

	cancel()

	err = waitForPumpError(t, handler.errCh)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestClient_WritePump_WriteError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler := testWriteHandler{
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		upgrader: websocket.Upgrader{},

		clientCh: make(chan *Client, 1),
		errCh:    make(chan error, 1),

		ctx:        ctx,
		pingPeriod: 10 * time.Second,
		writeWait:  time.Second,
	}

	server := httptest.NewServer(&handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	client := waitForClient(t, handler.clientCh)

	if err := client.conn.Close(); err != nil {
		t.Fatalf("close server connection: %v", err)
	}

	msg := "hello"

	client.send <- []byte(msg)

	err = waitForPumpError(t, handler.errCh)

	if err == nil {
		t.Fatalf("got: %v; want: write error", nil)
	}
}

func TestClient_WritePump_ChannelClosed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler := testWriteHandler{
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		upgrader: websocket.Upgrader{},

		clientCh: make(chan *Client, 1),
		errCh:    make(chan error, 1),

		ctx:        ctx,
		pingPeriod: 10 * time.Second,
		writeWait:  time.Second,
	}

	server := httptest.NewServer(&handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	client := waitForClient(t, handler.clientCh)

	close(client.send)

	err = waitForPumpError(t, handler.errCh)
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}

func TestClient_WritePump_InvalidPingPeriod(t *testing.T) {
	client := NewClient(nil)

	err := client.WritePump(
		context.Background(),
		0,
		time.Second,
	)

	if err == nil {
		t.Fatal("expected err, got nil")
	}

	err = client.WritePump(
		context.Background(),
		-1,
		time.Second,
	)

	if err == nil {
		t.Fatal("expected err, got nil")
	}
}

func TestClient_WritePump_InvalidWriteWait(t *testing.T) {
	client := NewClient(nil)

	err := client.WritePump(
		context.Background(),
		time.Second,
		0,
	)
	if err == nil {
		t.Fatal("expected err, got nil")
	}

	err = client.WritePump(
		context.Background(),
		time.Second,
		-1,
	)
	if err == nil {
		t.Fatal("expected err, got nil")
	}
}

func TestClient_ReadPump_Disconnect(t *testing.T) {
	handler := &TestHandler{
		log: slog.New(
			slog.NewTextHandler(io.Discard, nil),
		),
		upgrader: websocket.Upgrader{},
		errCh:    make(chan error, 1),

		maxMessageSize: int64(64),
		pongWait:       time.Second * 10,
	}

	server := httptest.NewServer(handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := conn.Close(); err != nil {
		t.Fatalf("close connection: %v", err)
	}

	select {
	case err := <-handler.errCh:
		if err == nil {
			t.Fatal("expected read pump error, got nil")
		}

	case <-time.After(time.Second):
		t.Fatal("read pump did not stop after connection closed")
	}
}

func TestClient_ReadPump_ReadLimit(t *testing.T) {
	handler := &TestHandler{
		log: slog.New(
			slog.NewTextHandler(io.Discard, nil),
		),
		upgrader: websocket.Upgrader{},
		errCh:    make(chan error, 1),

		maxMessageSize: int64(64),
		pongWait:       time.Second * 10,
	}

	server := httptest.NewServer(handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	message := make([]byte, 128)

	if err := conn.WriteMessage(websocket.BinaryMessage, message); err != nil {
		t.Fatalf("write message: %v", err)
	}

	select {
	case err := <-handler.errCh:
		if !errors.Is(err, websocket.ErrReadLimit) {
			t.Fatalf("got err: %v; want: %v", err, websocket.ErrReadLimit)
		}

	case <-time.After(time.Second):
		t.Fatal("read pump did not stop after too big message")
	}
}

func TestClient_ReadPump_ReadDeadline(t *testing.T) {
	handler := &TestHandler{
		log: slog.New(
			slog.NewTextHandler(io.Discard, nil),
		),
		upgrader: websocket.Upgrader{},
		errCh:    make(chan error, 1),

		maxMessageSize: int64(64),
		pongWait:       100 * time.Millisecond,
	}

	server := httptest.NewServer(handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	select {
	case err := <-handler.errCh:
		var netErr net.Error

		if !errors.As(err, &netErr) {
			t.Fatalf("expected net.Error, got %v", err)
		}

		if !netErr.Timeout() {
			t.Fatalf("expected timeout error, got %v", err)
		}

	case <-time.After(time.Second):
		t.Fatal("read pump did not stop after read deadline")
	}
}

func TestClient_ReadPump_PongExtendsDeadline(t *testing.T) {
	handler := &TestHandler{
		log: slog.New(
			slog.NewTextHandler(io.Discard, nil),
		),
		upgrader: websocket.Upgrader{},
		errCh:    make(chan error, 1),

		maxMessageSize: int64(64),
		pongWait:       400 * time.Millisecond,
	}

	server := httptest.NewServer(handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	// Wait before sending Pong.
	select {
	case err := <-handler.errCh:
		t.Fatalf("read pump stopped before pong: %v", err)

	case <-time.After(200 * time.Millisecond):
	}

	// Send Pong before the initial deadline expires.
	if err := conn.WriteControl(
		websocket.PongMessage,
		nil,
		time.Now().Add(time.Second),
	); err != nil {
		t.Fatalf("send pong: %v", err)
	}

	// ReadPump must survive the initial deadline.
	select {
	case err := <-handler.errCh:
		t.Fatalf("read pump stopped despite pong: %v", err)

	case <-time.After(250 * time.Millisecond):
	}

	// Without additional Pong messages, the extended
	// deadline must eventually expire.
	select {
	case err := <-handler.errCh:
		var netErr net.Error

		if !errors.As(err, &netErr) {
			t.Fatalf("expected net.Error, got %v", err)
		}

		if !netErr.Timeout() {
			t.Fatalf("expected timeout error, got %v", err)
		}

	case <-time.After(time.Second):
		t.Fatal("read pump did not stop after extended deadline")
	}
}

func TestClient_ReadPump_ValidMessage(t *testing.T) {
	handler := &TestHandler{
		log: slog.New(
			slog.NewTextHandler(io.Discard, nil),
		),
		upgrader: websocket.Upgrader{},
		errCh:    make(chan error, 1),

		maxMessageSize: int64(64),
		pongWait:       10 * time.Second,
	}

	server := httptest.NewServer(handler)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	// Send a valid message within the read limit.
	if err := conn.WriteMessage(
		websocket.TextMessage,
		[]byte("hello"),
	); err != nil {
		t.Fatalf("write message: %v", err)
	}

	// Send a normal WebSocket Close frame.
	if err := conn.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(
			websocket.CloseNormalClosure,
			"",
		),
		time.Now().Add(time.Second),
	); err != nil {
		t.Fatalf("send close message: %v", err)
	}

	// ReadPump must stop because of the normal closure,
	// not because of the valid message.
	select {
	case err := <-handler.errCh:
		if !websocket.IsCloseError(
			err,
			websocket.CloseNormalClosure,
		) {
			t.Fatalf("expected normal closure error, got %v", err)
		}

	case <-time.After(time.Second):
		t.Fatal("read pump did not stop after normal closure")
	}
}
