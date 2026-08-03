package simulator

import (
	"bufio"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type Exchange struct {
	name     string
	log      *slog.Logger
	updates  chan<- domain.PriceUpdate
	endpoint string
}

type message struct {
	Symbol    string  `json:"symbol"`
	Price     float64 `json:"price"`
	Timestamp int64   `json:"timestamp"`
}

func New(name string, endpoint string, updates chan<- domain.PriceUpdate, log *slog.Logger) *Exchange {
	return &Exchange{
		name:     name,
		log:      log,
		updates:  updates,
		endpoint: endpoint,
	}
}

func (e *Exchange) Start(ctx context.Context) {
	conn, err := net.Dial("tcp", e.endpoint)
	if err != nil {
		e.log.Error("failed to connect to exchange", slog.String("exchange", e.name), slog.Any("error", err))
		return
	}
	defer conn.Close()
	e.log.Info("connected to exchange", slog.String("exchange", e.name), slog.String("endpoint", e.endpoint))

	var msg message
	scanner := bufio.NewScanner(conn)

	for scanner.Scan() {

		if ctx.Err() != nil {
			return
		}

		line := scanner.Bytes()
		if err := json.Unmarshal(line, &msg); err != nil {
			e.log.Error("unmarshal update error", slog.String("exchange", e.name), slog.Any("error", err))
			continue
		}
		update := domain.PriceUpdate{
			Pair:      domain.Pair(msg.Symbol),
			Exchange:  domain.Exchange(e.name),
			Price:     msg.Price,
			Timestamp: time.UnixMilli(msg.Timestamp),
		}
		select {
		case <-ctx.Done():
			return
		case e.updates <- update:
		}

	}
	if err := scanner.Err(); err != nil {
		e.log.Error("scanner error", slog.String("exchange", e.name), slog.Any("error", err))
	}
}
