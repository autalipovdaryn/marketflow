package websocket

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type Handler struct {
	hub      *Hub
	upgrader websocket.Upgrader
	log      *slog.Logger

	pongWait   time.Duration
	pingPeriod time.Duration
	writeWait  time.Duration
}

func NewHandler(hub *Hub, log *slog.Logger) *Handler {
	return &Handler{
		hub:      hub,
		upgrader: websocket.Upgrader{},
		log:      log,

		pongWait:   pongWait,
		pingPeriod: pingPeriod,
		writeWait:  writeWait,
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.log.Error("websocket upgrade failed", slog.Any("error", err))
		return
	}
	defer conn.Close()

	client := NewClient(conn)

	if !h.hub.Register(client) {
		h.log.Debug("websocket registration rejected: hub is shutting down")
		return
	}
	defer h.hub.Unregister(client)

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	wg := sync.WaitGroup{}

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer cancel()
		defer conn.Close()

		if err := client.WritePump(ctx, h.pingPeriod, h.writeWait); err != nil {
			h.log.Debug(
				"websocket write pump stopped",
				"error", err,
			)
		}
	}()

	if err := client.ReadPump(h.pongWait, maxMessageSize); err != nil {
		h.log.Debug("websocket read pump stopped", slog.Any("error", err))
	}

	cancel()

	conn.Close()

	wg.Wait()
}
