package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

const (
	dialTimeout  = 5 * time.Second
	pingWait     = 60 * time.Second
	writeWait    = time.Second
	closeTimeout = time.Second
)

func logDisconnect(log *slog.Logger, err error) {
	if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
		log.Info("websocket closed normally")
		return
	}

	log.Error("websocket disconnected unexpectedly", slog.Any("error", err))
}

func main() {
	wsURL := flag.String("url", "ws://localhost:8080/api/v1/ws", "WebSocket server URL")
	pongMode := flag.Bool("pong", true, "respond to server ping messages")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	ctx, cancel := context.WithTimeout(context.Background(), dialTimeout)
	defer cancel()

	log.Info("connecting to websocket")
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, *wsURL, nil)
	if err != nil {
		log.Error("failed connect to websocket", slog.Any("error", err))
		return
	}
	defer conn.Close()
	log.Info("websocket connected")

	if err := conn.SetReadDeadline(time.Now().Add(pingWait)); err != nil {
		log.Error("set read deadline error", slog.Any("error", err))
		return
	}

	defaultPingHandler := conn.PingHandler()

	conn.SetPingHandler(func(appData string) error {
		log.Debug("ping received")

		if err := conn.SetReadDeadline(time.Now().Add(pingWait)); err != nil {
			return err
		}

		if !*pongMode {
			log.Debug("pong skipped")
			return nil
		}

		if err := defaultPingHandler(appData); err != nil {
			return err
		}

		log.Debug("pong sent")
		return nil
	})

	readErrCh := make(chan error, 1)
	go func() {
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				readErrCh <- err
				return
			}
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(quit)

	select {
	case <-quit:
		log.Info("shutdown requested")

		if err := conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(writeWait)); err != nil {
			log.Error("write close message error", slog.Any("error", err))
			_ = conn.Close()
			<-readErrCh
			return
		}

		select {
		case err := <-readErrCh:
			logDisconnect(log, err)

		case <-time.After(closeTimeout):
			log.Warn("close handshake timeout")

			_ = conn.Close()
			<-readErrCh
		}
	case err := <-readErrCh:
		logDisconnect(log, err)
	}

	log.Info("websocket disconnected")
}
