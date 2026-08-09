package http

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

func TestServer(t *testing.T) {
	store := &fakeStore{
		update: domain.PriceUpdate{
			Pair:     "BTCUSDT",
			Exchange: "exchange1",
			Price:    100000,
		},
		exists: true,
	}

	handler := New(store, slog.Default())

	server := NewServer(handler, ":8080")

	testServer := httptest.NewServer(server.srv.Handler)
	defer testServer.Close()

	resp, err := http.Get(testServer.URL + "/api/v1/prices/BTCUSDT")
	if err != nil {
		t.Fatalf("failed to send request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("got status %d; want %d;", resp.StatusCode, http.StatusOK)
	}

	if contentType := resp.Header.Get("Content-Type"); contentType != "application/json" {
		t.Errorf("got Content-Type %s; want %s", contentType, "application/json")
	}

	var got domain.PriceUpdate
	if err = json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if got != store.update {
		t.Errorf("got %v; want %v", got, store.update)
	}

}
