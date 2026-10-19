package http

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/market"
)

type fakeHistoryProvider struct {
	updates []domain.PriceUpdate
	err     error

	gotExchange domain.Exchange
	gotPair     domain.Pair
	gotFrom     time.Time
	gotTo       time.Time
	gotLimit    int
	gotOffset   int

	called bool
}

func (f *fakeHistoryProvider) History(
	ctx context.Context,
	exchange domain.Exchange,
	pair domain.Pair,
	from time.Time,
	to time.Time,
	limit int,
	offset int,
) ([]domain.PriceUpdate, error) {
	f.called = true
	f.gotExchange = exchange
	f.gotPair = pair
	f.gotFrom = from
	f.gotTo = to
	f.gotLimit = limit
	f.gotOffset = offset

	return f.updates, f.err
}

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

func TestGetPriceHistory_Empty(t *testing.T) {
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-14T11:00:00Z", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)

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

	got := make([]domain.PriceUpdate, 0)

	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if len(got) != 0 {
		t.Errorf("got %v; want %v", len(got), 0)
	}

	if got == nil {
		t.Errorf("got %v; want %v", got, history.updates)
	}
}

func TestGetPriceHistory_MissingFrom(t *testing.T) {
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?to=2026-10-14T11:00:00Z", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusBadRequest)
	}

}

func TestGetPriceHistory_MissingTo(t *testing.T) {
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusBadRequest)
	}

}

func TestGetPriceHistory_InvalidFrom(t *testing.T) {
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-1410:00:0&to=2026-10-14T11:00:00Z", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestGetPriceHistory_InvalidTo(t *testing.T) {
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-1411:00:0", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestGetPriceHistory_FromAfterTo(t *testing.T) {
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T11:00:00Z&to=2026-10-14T10:00:00Z", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestGetPriceHistory_ProviderError(t *testing.T) {
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     errors.New("provider error"),
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-14T11:00:00Z", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusInternalServerError)
	}
}

func TestGetPriceHistory_PassesCorrectArguments(t *testing.T) {
	store := &fakeStore{}
	stats := &fakePriceStats{}
	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
	}

	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-14T11:00:00Z",
		nil,
	)

	req.SetPathValue("exchange", "exchange2")
	req.SetPathValue("pair", "ETHUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d; want %d", rec.Code, http.StatusOK)
	}

	if !history.called {
		t.Fatal("history provider was not called")
	}

	if history.gotExchange != "exchange2" {
		t.Errorf(
			"got exchange %q; want %q",
			history.gotExchange,
			"exchange2",
		)
	}

	if history.gotPair != "ETHUSDT" {
		t.Errorf(
			"got pair %q; want %q",
			history.gotPair,
			"ETHUSDT",
		)
	}

	wantFrom, _ := time.Parse(
		time.RFC3339,
		"2026-10-14T10:00:00Z",
	)

	wantTo, _ := time.Parse(
		time.RFC3339,
		"2026-10-14T11:00:00Z",
	)

	if !history.gotFrom.Equal(wantFrom) {
		t.Errorf(
			"got from %v; want %v",
			history.gotFrom,
			wantFrom,
		)
	}

	if !history.gotTo.Equal(wantTo) {
		t.Errorf(
			"got to %v; want %v",
			history.gotTo,
			wantTo,
		)
	}
}

func TestGetPriceHistory_OK(t *testing.T) {
	store := &fakeStore{}
	stats := &fakePriceStats{}

	baseTime := time.Date(
		2026, 10, 14,
		10, 15, 0, 0,
		time.UTC,
	)

	history := &fakeHistoryProvider{
		updates: []domain.PriceUpdate{
			{
				Exchange:  "exchange1",
				Pair:      "BTCUSDT",
				Price:     100000,
				Timestamp: baseTime,
			},
			{
				Exchange:  "exchange1",
				Pair:      "BTCUSDT",
				Price:     100100,
				Timestamp: baseTime.Add(time.Minute),
			},
		},
	}

	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-14T11:00:00Z", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)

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

	got := make([]domain.PriceUpdate, 0)

	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if len(got) != len(history.updates) {
		t.Fatalf(
			"got %d updates; want %d",
			len(got),
			len(history.updates),
		)
	}

	if got == nil {
		t.Errorf("got %v; want %v", got, history.updates)
	}

	for i := range got {
		if got[i].Exchange != history.updates[i].Exchange {
			t.Errorf("got %v; want %v", got[i].Exchange, history.updates[i].Exchange)
		}

		if got[i].Pair != history.updates[i].Pair {
			t.Errorf("got %v; want %v", got[i].Pair, history.updates[i].Pair)
		}

		if got[i].Price != history.updates[i].Price {
			t.Errorf("got %v; want %v", got[i].Price, history.updates[i].Price)
		}

		if !got[i].Timestamp.Equal(history.updates[i].Timestamp) {
			t.Errorf("got %v; want %v", got[i].Timestamp, history.updates[i].Timestamp)
		}
	}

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

	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, slog.Default())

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
	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, slog.Default())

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

	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, slog.Default())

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

	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, slog.Default())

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

	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, slog.Default())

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

	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, slog.Default())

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

	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, slog.Default())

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

	history := &fakeHistoryProvider{}
	handler := New(store, stats, history, slog.Default())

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

func TestGetPriceHistory_DefaultPagination(t *testing.T) {

	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-14T11:00:00Z", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusOK)
	}

	if history.gotLimit != 100 {
		t.Errorf("got limit %d; want %d", history.gotLimit, 100)
	}

	if history.gotOffset != 0 {
		t.Errorf("got offset %d; want %d", history.gotOffset, 0)
	}

}

// TestGetPriceHistory_CustomPagination
func TestGetPriceHistory_CustomPagination(t *testing.T) {
	//     ?limit=50&offset=100
	//     provider получает 50, 100
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-14T11:00:00Z&limit=50&offset=100", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusOK)
	}

	if history.gotLimit != 50 {
		t.Errorf("got limit %d; want %d", history.gotLimit, 50)
	}

	if history.gotOffset != 100 {
		t.Errorf("got offset %d; want %d", history.gotOffset, 100)
	}

}

// TestGetPriceHistory_InvalidLimit
func TestGetPriceHistory_InvalidLimit(t *testing.T) {
	//     limit=abc → 400
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-14T11:00:00Z&limit=abc&offset=100", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusBadRequest)
	}
}

// TestGetPriceHistory_LimitZero
func TestGetPriceHistory_LimitZero(t *testing.T) {
	//     limit=0 → 400
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-14T11:00:00Z&limit=0&offset=100", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusBadRequest)
	}
}

// TestGetPriceHistory_LimitTooLarge
func TestGetPriceHistory_LimitTooLarge(t *testing.T) {
	//     limit=1001 → 400
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-14T11:00:00Z&limit=1001&offset=100", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusBadRequest)
	}
}

// TestGetPriceHistory_InvalidOffset
func TestGetPriceHistory_InvalidOffset(t *testing.T) {
	//     offset=abc → 400
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-14T11:00:00Z&limit=50&offset=abc", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusBadRequest)
	}

}

// TestGetPriceHistory_NegativeOffset
func TestGetPriceHistory_NegativeOffset(t *testing.T) {
	//     offset=-1 → 400
	store := &fakeStore{}
	stats := &fakePriceStats{}

	history := &fakeHistoryProvider{
		updates: make([]domain.PriceUpdate, 0),
		err:     nil,
	}
	handler := New(store, stats, history, slog.Default())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/prices/{exchange}/{pair}/history?from=2026-10-14T10:00:00Z&to=2026-10-14T11:00:00Z&limit=50&offset=-1", nil)
	req.SetPathValue("exchange", "exchange1")
	req.SetPathValue("pair", "BTCUSDT")

	rec := httptest.NewRecorder()

	handler.GetPriceHistory(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d; want %d", rec.Code, http.StatusBadRequest)
	}

}
