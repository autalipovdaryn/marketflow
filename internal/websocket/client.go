package websocket

import "github.com/gorilla/websocket"

type Client struct {
	conn *websocket.Conn
}

func NewClient(conn *websocket.Conn) *Client {
	return &Client{
		conn: conn,
	}
}
