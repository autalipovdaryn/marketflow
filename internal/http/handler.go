package http

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type PriceStore interface {
	Get(
		exchange domain.Exchange,
		pair domain.Pair,
	) (domain.PriceUpdate, bool)
}

type Handler struct {
	store PriceStore
	log   *slog.Logger
}

func New(store PriceStore, log *slog.Logger) *Handler {
	return &Handler{
		store: store,
		log:   log,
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
