package simulator

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type Exchange struct {
	name     string
	log      *slog.Logger
	endpoint string
}

type message struct {
	Symbol    string  `json:"symbol"`
	Price     float64 `json:"price"`
	Timestamp int64   `json:"timestamp"`
}

func New(name string, endpoint string, log *slog.Logger) *Exchange {
	return &Exchange{
		name:     name,
		log:      log,
		endpoint: endpoint,
	}
}

func (e *Exchange) Name() string {
	return e.name
}

func (e *Exchange) Start(ctx context.Context, updates chan<- domain.PriceUpdate) error {
	const op = "exchange.simulator.Start"
	conn, err := net.Dial("tcp", e.endpoint)
	if err != nil {
		return fmt.Errorf("%s: exchange %s: %w", op, e.name, err)
	}
	defer conn.Close()
	e.log.Info("connected to exchange", slog.String("exchange", e.name), slog.String("endpoint", e.endpoint))

	done := make(chan struct{})

	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-done:
		}
	}()

	defer close(done)

	var msg message
	scanner := bufio.NewScanner(conn)

	for scanner.Scan() {

		if ctx.Err() != nil {
			return nil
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
			return nil
		case updates <- update:
		}

	}
	if ctx.Err() != nil {
		return nil
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("%s: exchange %s: %w", op, e.name, err)
	}
	return nil
}
