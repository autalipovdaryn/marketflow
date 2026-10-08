package http

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/market"
)

type fakePriceStats struct {
	stats market.PriceStats
	ok    bool

	gotExchange domain.Exchange
	gotPair     domain.Pair
}

func (f *fakePriceStats) Stats(exchange domain.Exchange, pair domain.Pair) (market.PriceStats, bool) {
	f.gotExchange = exchange
	f.gotPair = pair

	return f.stats, f.ok
}

type fakeStore struct {
	update domain.PriceUpdate
	exists bool
}

func (f *fakeStore) Get(exchange domain.Exchange, pair domain.Pair) (domain.PriceUpdate, bool) {
	return f.update, f.exists
}

func TestGetPriceStats_OK(t *testing.T) {
	store := &fakeStore{}

	stats := &fakePriceStats{
		stats: market.PriceStats{
			Exchange: "exchange1",
			Pair:     "BTCUSDT",

			Min:   100000,
			Max:   100000,
			Avg:   100000,
			Count: 1,
		},
		ok: true,
	}

	handler := New(store, stats, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/stats", nil)

	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.getPriceStats(rec, req)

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

	var got market.PriceStats

	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if got != stats.stats {
		t.Errorf("got %v; want %v", got, stats.stats)
	}

}

func TestGetPriceStats_NotFound(t *testing.T) {
	store := &fakeStore{}

	stats := &fakePriceStats{
		stats: market.PriceStats{
			Exchange: "exchange1",
			Pair:     "BTCUSDT",

			Min:   100000,
			Max:   100000,
			Avg:   100000,
			Count: 1,
		},
		ok: false,
	}

	handler := New(store, stats, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/stats", nil)

	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.getPriceStats(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Errorf("got status code %d; want %d", rec.Code, http.StatusNotFound)
	}

}

func TestGetPriceStats_BadRequest(t *testing.T) {
	store := &fakeStore{}

	stats := &fakePriceStats{
		stats: market.PriceStats{
			Exchange: "exchange1",
			Pair:     "BTCUSDT",

			Min:   100000,
			Max:   100000,
			Avg:   100000,
			Count: 1,
		},
		ok: true,
	}

	handler := New(store, stats, slog.Default())

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/v1/prices/exchange1/BTCUSDT",
		nil,
	)

	req.SetPathValue("exchange", "")
	req.SetPathValue("pair", "")

	rec := httptest.NewRecorder()

	handler.getPriceStats(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusBadRequest)
	}

}

func TestGetPriceStats_SeparateMarkets(t *testing.T) {
	store := &fakeStore{}

	stats := &fakePriceStats{
		stats: market.PriceStats{
			Exchange: "exchange2",
			Pair:     "BTCUSDT",
			Min:      200,
			Max:      220,
			Avg:      210,
			Count:    3,
		},
		ok: true,
	}

	handler := New(store, stats, slog.Default())

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/v1/prices/exchange2/BTCUSDT/stats",
		nil,
	)

	req.SetPathValue("exchange", "exchange2")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.getPriceStats(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf(
			"got status %d; want %d",
			rec.Code,
			http.StatusOK,
		)
	}

	if stats.gotExchange != "exchange2" {
		t.Errorf(
			"got exchange %q; want %q",
			stats.gotExchange,
			"exchange2",
		)
	}

	if stats.gotPair != "BTCUSDT" {
		t.Errorf(
			"got pair %q; want %q",
			stats.gotPair,
			"BTCUSDT",
		)
	}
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

	stats := &fakePriceStats{}

	handler := New(store, stats, slog.Default())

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

	stats := &fakePriceStats{}

	handler := New(store, stats, slog.Default())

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

	stats := &fakePriceStats{}

	handler := New(store, stats, slog.Default())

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

	stats := &fakePriceStats{}

	handler := New(store, stats, slog.Default())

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
