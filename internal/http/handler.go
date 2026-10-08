package http

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/market"
)

type PriceStore interface {
	Get(exchange domain.Exchange, pair domain.Pair) (domain.PriceUpdate, bool)
}

type StatsProvider interface {
	Stats(exchange domain.Exchange, pair domain.Pair) (market.PriceStats, bool)
}

type Handler struct {
	store      PriceStore
	aggregator StatsProvider
	log        *slog.Logger
}

func New(store PriceStore, aggregator StatsProvider, log *slog.Logger) *Handler {
	return &Handler{
		store:      store,
		aggregator: aggregator,
		log:        log,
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
		h.log.Error(
			"write response error",
			slog.Any("error", err),
		)

		http.Error(
			w,
			http.StatusText(http.StatusInternalServerError),
			http.StatusInternalServerError,
		)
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
		h.log.Error(
			"write response error",
			slog.Any("error", err),
		)

		http.Error(
			w,
			http.StatusText(http.StatusInternalServerError),
			http.StatusInternalServerError,
		)
	}
}
