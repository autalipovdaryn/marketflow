//go:build integration

package postgres

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestRepository_WriteBatch(t *testing.T) {
	databaseURL := os.Getenv("TEST_DATABASE_URL")

	if databaseURL == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}

	_, err = pool.Exec(
		ctx,
		"TRUNCATE TABLE price_updates RESTART IDENTITY;",
	)
	if err != nil {
		t.Fatalf("truncate price_updates: %v", err)
	}

	repo := New(pool)

	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), "TRUNCATE TABLE price_updates RESTART IDENTITY;")
		if err != nil {
			t.Errorf("cleanup database: %v", err)
		}
	})

	baseTime := time.Date(
		2026, 9, 21,
		12, 0, 0, 0,
		time.UTC,
	)

	updates := []domain.PriceUpdate{
		{
			Exchange:  "exchange1",
			Pair:      "BTCUSDT",
			Price:     100101,
			Timestamp: baseTime,
		},
		{
			Exchange:  "exchange1",
			Pair:      "ETHUSDT",
			Price:     3000,
			Timestamp: baseTime.Add(time.Second),
		},
		{
			Exchange:  "exchange2",
			Pair:      "BTCUSDT",
			Price:     100100,
			Timestamp: baseTime.Add(2 * time.Second),
		},
	}

	if err = repo.WriteBatch(ctx, updates); err != nil {
		t.Fatal(err)
	}

	rows, err := pool.Query(
		ctx,
		`SELECT exchange, pair, price, event_time
		FROM price_updates
		ORDER BY id;`,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	var results []domain.PriceUpdate
	for rows.Next() {
		var res domain.PriceUpdate
		if err = rows.Scan(
			&res.Exchange,
			&res.Pair,
			&res.Price,
			&res.Timestamp,
		); err != nil {
			t.Fatal(err)
		}
		results = append(results, res)
	}

	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	var createdAt time.Time
	if err = pool.QueryRow(
		ctx,
		`SELECT created_at
		FROM price_updates
		LIMIT 1;`,
	).Scan(&createdAt); err != nil {
		t.Fatal(err)
	}

	if len(results) != len(updates) {
		t.Fatalf(
			"got %d price updates; want %d",
			len(results),
			len(updates),
		)
	}

	for i := range updates {
		if results[i].Exchange != updates[i].Exchange {
			t.Fatalf(
				"update[%d].Exchange = %s; want %s",
				i,
				results[i].Exchange,
				updates[i].Exchange,
			)
		}

		if results[i].Pair != updates[i].Pair {
			t.Fatalf(
				"update[%d].Pair = %s; want %s",
				i,
				results[i].Pair,
				updates[i].Pair,
			)
		}

		if results[i].Price != updates[i].Price {
			t.Fatalf(
				"update[%d].Price = %v; want %v",
				i,
				results[i].Price,
				updates[i].Price,
			)
		}

		if !results[i].Timestamp.Equal(updates[i].Timestamp) {
			t.Fatalf(
				"update[%d].Timestamp = %v; want %v",
				i,
				results[i].Timestamp,
				updates[i].Timestamp,
			)
		}
	}

	if createdAt.IsZero() {
		t.Fatal("created_at is zero")
	}

}

func TestRepository_WriteBatchEmpty(t *testing.T) {
	databaseURL := os.Getenv("TEST_DATABASE_URL")

	if databaseURL == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}

	_, err = pool.Exec(
		ctx,
		"TRUNCATE TABLE price_updates RESTART IDENTITY;",
	)
	if err != nil {
		t.Fatalf("truncate price_updates: %v", err)
	}

	repo := New(pool)

	if err := repo.WriteBatch(ctx, nil); err != nil {
		t.Fatal(err)
	}

	var count int
	if err = pool.QueryRow(
		ctx,
		`SELECT COUNT(*) FROM price_updates;`,
	).Scan(&count); err != nil {
		t.Fatal(err)
	}

	if count != 0 {
		t.Fatalf("got %d rows; want 0", count)
	}

}
