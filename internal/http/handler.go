package http

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/market"
)

type PriceStore interface {
	Get(exchange domain.Exchange, pair domain.Pair) (domain.PriceUpdate, bool)
}

type StatsProvider interface {
	Stats(exchange domain.Exchange, pair domain.Pair) (market.PriceStats, bool)
}

type HistoryProvider interface {
	History(ctx context.Context, exchange domain.Exchange, pair domain.Pair, from time.Time, to time.Time) ([]domain.PriceUpdate, error)
}

type Handler struct {
	store      PriceStore
	aggregator StatsProvider
	history    HistoryProvider
	log        *slog.Logger
}

func New(store PriceStore, aggregator StatsProvider, history HistoryProvider, log *slog.Logger) *Handler {
	return &Handler{
		store:      store,
		aggregator: aggregator,
		history:    history,
		log:        log,
	}
}

func (h *Handler) GetPriceHistory(w http.ResponseWriter, r *http.Request) {
	exchange := strings.TrimSpace(r.PathValue("exchange"))
	pair := strings.TrimSpace(r.PathValue("pair"))
	if exchange == "" {
		http.Error(w, "exchange is required", http.StatusBadRequest)
		return
	}

	if pair == "" {
		http.Error(w, "pair is required", http.StatusBadRequest)
		return
	}

	fromString := r.URL.Query().Get("from")
	if fromString == "" {
		http.Error(w, "from is required", http.StatusBadRequest)
		return
	}

	toString := r.URL.Query().Get("to")
	if toString == "" {
		http.Error(w, "to is required", http.StatusBadRequest)
		return
	}

	from, err := time.Parse(time.RFC3339, fromString)
	if err != nil {
		http.Error(w, "invalid time; from", http.StatusBadRequest)
		return
	}

	to, err := time.Parse(time.RFC3339, toString)
	if err != nil {
		http.Error(w, "invalid time; to", http.StatusBadRequest)
		return
	}

	if from.After(to) {
		http.Error(w, "invalid time; from is after to", http.StatusBadRequest)
		return
	}

	updates, err := h.history.History(r.Context(), domain.Exchange(exchange), domain.Pair(pair), from, to)
	if err != nil {
		h.log.Error("get history error", slog.Any("error", err))
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(updates); err != nil {
		h.log.Error("write response error", slog.Any("error", err))
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
	}

}

func (h *Handler) getPriceStats(w http.ResponseWriter, r *http.Request) {
	exchange := strings.TrimSpace(r.PathValue("exchange"))
	pair := strings.TrimSpace(r.PathValue("pair"))

	if exchange == "" {
		http.Error(w, "exchange is required", http.StatusBadRequest)
		return
	}

	if pair == "" {
		http.Error(w, "pair is required", http.StatusBadRequest)
		return
	}

	stats, ok := h.aggregator.Stats(domain.Exchange(exchange), domain.Pair(pair))
	if !ok {
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(stats); err != nil {
		h.log.Error("write response error", slog.Any("error", err))
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
	}

}

func (h *Handler) GetPrice(w http.ResponseWriter, r *http.Request) {
	exchange := strings.TrimSpace(r.PathValue("exchange"))
	pair := strings.TrimSpace(r.PathValue("pair"))

	if exchange == "" {
		http.Error(w, "exchange is required", http.StatusBadRequest)
		return
	}

	if pair == "" {
		http.Error(w, "pair is required", http.StatusBadRequest)
		return
	}

	update, ok := h.store.Get(
		domain.Exchange(exchange),
		domain.Pair(pair),
	)
	if !ok {
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(update); err != nil {
		h.log.Error("write response error", slog.Any("error", err))
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
	}
}
