package http

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type fakeStore struct {
	update domain.PriceUpdate
	exists bool
}

func (f *fakeStore) Get(
	exchange domain.Exchange,
	pair domain.Pair,
) (domain.PriceUpdate, bool) {
	return f.update, f.exists
}

func TestGetPrice(t *testing.T) {
	store := &fakeStore{
		update: domain.PriceUpdate{
			Pair:     "BTCUSDT",
			Exchange: "exchange1",
			Price:    100000,
		},
		exists: true,
	}

	handler := New(store, slog.Default())

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/v1/prices/exchange1/BTCUSDT",
		nil,
	)

	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPrice(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusOK)
	}

	if contentType := rec.Header().Get("Content-Type"); contentType != "application/json" {
		t.Errorf(
			"got Content-Type %q; want %q",
			contentType,
			"application/json",
		)
	}

	var got domain.PriceUpdate

	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if got != store.update {
		t.Errorf("got %v; want %v", got, store.update)
	}
}

func TestGetPriceNotFound(t *testing.T) {
	store := &fakeStore{
		update: domain.PriceUpdate{
			Pair:     "BTCUSDT",
			Exchange: "exchange1",
			Price:    100000,
		},
		exists: false,
	}

	handler := New(store, slog.Default())

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/v1/prices/exchange1/BTCUSDT",
		nil,
	)

	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPrice(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Errorf(
			"got status code %d; want %d",
			rec.Code,
			http.StatusNotFound,
		)
	}
}

func TestGetPriceMissingPair(t *testing.T) {
	store := &fakeStore{
		update: domain.PriceUpdate{
			Pair:     "BTCUSDT",
			Exchange: "exchange1",
			Price:    100000,
		},
		exists: true,
	}

	handler := New(store, slog.Default())

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/v1/prices/exchange1/",
		nil,
	)

	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "")

	rec := httptest.NewRecorder()

	handler.GetPrice(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf(
			"got status %d; want %d",
			rec.Code,
			http.StatusBadRequest,
		)
	}
}

func TestGetPriceMissingExchange(t *testing.T) {
	store := &fakeStore{
		update: domain.PriceUpdate{
			Pair:     "BTCUSDT",
			Exchange: "exchange1",
			Price:    100000,
		},
		exists: true,
	}

	handler := New(store, slog.Default())

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/v1/prices//BTCUSDT",
		nil,
	)

	req.SetPathValue("exchange", "")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPrice(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf(
			"got status %d; want %d",
			rec.Code,
			http.StatusBadRequest,
		)
	}
}
