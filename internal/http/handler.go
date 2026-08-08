package http

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type PriceStore interface {
	Get(pair domain.Pair) (domain.PriceUpdate, bool)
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
	if r.Method != http.MethodGet {
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}

	pair := r.PathValue("pair")
	pair = strings.TrimSpace(pair)

	if pair == "" {
		http.Error(w, "pair is require", http.StatusBadRequest)
		return
	}

	update, ok := h.store.Get(domain.Pair(pair))
	if !ok {
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(update); err != nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		h.log.Error("write message to client error", slog.Any("error", err))
	}
}
