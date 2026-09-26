//go:build integration

package redis

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/redis/go-redis/v9"
)

func TestRedisRepository_SetGetData(t *testing.T) {

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	baseTime := time.Date(
		2026, 9, 21,
		12, 0, 0, 0,
		time.UTC,
	)

	update := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100101,
		Timestamp: baseTime,
	}

	repo, client := newTestRepository(t)

	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_ = client.FlushDB(cleanupCtx).Err()
		_ = client.Close()
	})

	if err := repo.SetLatest(ctx, update); err != nil {
		t.Fatal(err)
	}

	resUpdate, ok, err := repo.GetLatest(ctx, update.Exchange, update.Pair)
	if err != nil {
		t.Fatal(err)
	}

	if !ok {
		t.Fatalf("got: %v; Want: %v", resUpdate, update)
	}

	if resUpdate.Exchange != update.Exchange {
		t.Fatalf("got: %v; Want: %v", resUpdate.Exchange, update.Exchange)
	}

	if resUpdate.Pair != update.Pair {
		t.Fatalf("got: %v; Want: %v", resUpdate.Pair, update.Pair)
	}

	if resUpdate.Price != update.Price {
		t.Fatalf("got: %v; Want: %v", resUpdate.Price, update.Price)
	}

	if !resUpdate.Timestamp.Equal(update.Timestamp) {
		t.Fatalf("got: %v; Want: %v", resUpdate.Timestamp, update.Timestamp)
	}

}

func TestRedisRepository_UnknownKey(t *testing.T) {

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	repo, client := newTestRepository(t)

	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_ = client.FlushDB(cleanupCtx).Err()
		_ = client.Close()
	})

	_, ok, err := repo.GetLatest(ctx, "unknown", "key")
	if err != nil {
		t.Fatal(err)
	}

	if ok {
		t.Fatal("expected key to be missing")
	}

}

func TestRedisRepository_SeparateExchanges(t *testing.T) {

	baseTime := time.Date(
		2026, 9, 21,
		12, 0, 0, 0,
		time.UTC,
	)

	update1 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100101,
		Timestamp: baseTime,
	}

	update2 := domain.PriceUpdate{
		Exchange:  "exchange2",
		Pair:      "BTCUSDT",
		Price:     100100,
		Timestamp: baseTime.Add(2 * time.Second),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	repo, client := newTestRepository(t)

	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_ = client.FlushDB(cleanupCtx).Err()
		_ = client.Close()
	})

	if err := repo.SetLatest(ctx, update1); err != nil {
		t.Fatal(err)
	}

	if err := repo.SetLatest(ctx, update2); err != nil {
		t.Fatal(err)
	}

	res1, ok, err := repo.GetLatest(ctx, update1.Exchange, update1.Pair)
	if err != nil {
		t.Fatal(err)
	}

	if !ok {
		t.Fatalf("got: %v; Want: %v", ok, true)
	}

	if res1.Exchange != update1.Exchange {
		t.Fatalf("got: %v; Want: %v", res1.Exchange, update1.Exchange)
	}

	if res1.Pair != update1.Pair {
		t.Fatalf("got: %v; Want: %v", res1.Pair, update1.Pair)
	}

	if res1.Price != update1.Price {
		t.Fatalf("got: %v; Want: %v", res1.Price, update1.Price)
	}

	if !res1.Timestamp.Equal(update1.Timestamp) {
		t.Fatalf("got: %v; Want: %v", res1.Timestamp, update1.Timestamp)
	}

	res2, ok, err := repo.GetLatest(ctx, update2.Exchange, update2.Pair)
	if err != nil {
		t.Fatal(err)
	}

	if !ok {
		t.Fatalf("got: %v; Want: %v", ok, true)
	}

	if res2.Exchange != update2.Exchange {
		t.Fatalf("got: %v; Want: %v", res2.Exchange, update2.Exchange)
	}

	if res2.Pair != update2.Pair {
		t.Fatalf("got: %v; Want: %v", res2.Pair, update2.Pair)
	}

	if res2.Price != update2.Price {
		t.Fatalf("got: %v; Want: %v", res2.Price, update2.Price)
	}

	if !res2.Timestamp.Equal(update2.Timestamp) {
		t.Fatalf("got: %v; Want: %v", res2.Timestamp, update2.Timestamp)
	}

}

func newTestRepository(t *testing.T) (*repository, *redis.Client) {
	t.Helper()

	redisAddr := os.Getenv("TEST_REDIS_ADDR")
	if redisAddr == "" {
		t.Skip("TEST_REDIS_ADDR is not set")
	}

	client := redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})

	pingCtx, pingCancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(func() {
		pingCancel()
	})
	if err := client.Ping(pingCtx).Err(); err != nil {
		t.Fatal(err)
	}

	repo := New(client)

	return repo, client
}
