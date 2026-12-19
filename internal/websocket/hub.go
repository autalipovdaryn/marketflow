package websocket

import (
	"context"
	"sync"
)

type Hub struct {
	mu      sync.RWMutex
	clients map[*Client]struct{}

	closing bool
	drained chan struct{}
}

func NewHub() *Hub {
	return &Hub{
		clients: make(map[*Client]struct{}),
		drained: make(chan struct{}),
	}
}

func (h *Hub) Shutdown(ctx context.Context) error {
	var snapshot []*Client

	h.mu.Lock()

	if !h.closing {
		h.closing = true

		if len(h.clients) == 0 {
			close(h.drained)
		} else {
			snapshot = make([]*Client, 0, len(h.clients))

			for client := range h.clients {
				snapshot = append(snapshot, client)
			}
		}
	}

	h.mu.Unlock()

	for _, client := range snapshot {
		_ = client.conn.Close()
	}

	select {
	case <-h.drained:
		return nil

	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Hub) Register(client *Client) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closing {
		return false
	}

	h.clients[client] = struct{}{}

	return true
}

func (h *Hub) Unregister(client *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if _, exists := h.clients[client]; !exists {
		return
	}

	delete(h.clients, client)

	if h.closing && len(h.clients) == 0 {
		close(h.drained)
	}
}

func (h *Hub) Count() int {
	h.mu.RLock()
	defer h.mu.RUnlock()

	return len(h.clients)
}
