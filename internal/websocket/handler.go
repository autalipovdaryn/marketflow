package websocket

import (
	"log/slog"
	"net/http"

	"github.com/gorilla/websocket"
)

type Handler struct {
	hub      *Hub
	upgrader websocket.Upgrader
	log      *slog.Logger
}

func NewHandler(hub *Hub, log *slog.Logger) *Handler {
	return &Handler{
		hub:      hub,
		upgrader: websocket.Upgrader{},
		log:      log,
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.log.Error("websocket upgrade failed", "error", err)
		return
	}

	client := NewClient(conn)

	h.hub.Register(client)

	defer h.hub.Unregister(client)
	defer conn.Close()

	if err := client.ReadPump(pongWait, maxMessageSize); err != nil {
		h.log.Debug("websocket read pump stopped", "error", err)
	}
}
