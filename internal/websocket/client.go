package websocket

import (
	"context"
	"errors"
	"time"

	"github.com/gorilla/websocket"
)

type Client struct {
	conn *websocket.Conn
	send chan []byte
}

const (
	pongWait       = 60 * time.Second
	maxMessageSize = 4096

	writeWait     = 10 * time.Second
	pingPeriod    = 45 * time.Second
	sendQueueSize = 16
)

func NewClient(conn *websocket.Conn) *Client {
	return &Client{
		conn: conn,
		send: make(chan []byte, sendQueueSize),
	}
}

func (c *Client) WritePump(ctx context.Context, pingPeriod time.Duration, writeWait time.Duration) error {
	if pingPeriod <= 0 {
		return errors.New("ping period must be greater than zero")
	}

	if writeWait <= 0 {
		return errors.New("write wait must be greater than zero")
	}

	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()

	for {
		select {
		case message, ok := <-c.send:
			if !ok {
				return nil
			}

			if err := c.conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
				return err
			}

			if err := c.conn.WriteMessage(websocket.TextMessage, message); err != nil {
				return err
			}
		case <-ticker.C:
			if err := c.conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
				return err
			}

			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()

		}
	}
}

func (c *Client) ReadPump(pongWait time.Duration, maxMessageSize int64) error {
	c.conn.SetReadLimit(maxMessageSize)

	if err := c.conn.SetReadDeadline(time.Now().Add(pongWait)); err != nil {
		return err
	}

	c.conn.SetPongHandler(func(appData string) error {
		return c.conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	for {
		_, _, err := c.conn.ReadMessage()
		if err != nil {
			return err
		}
	}
}
