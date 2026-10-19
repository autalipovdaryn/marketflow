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

func assertPriceUpdateEqual(
	t *testing.T,
	got domain.PriceUpdate,
	want domain.PriceUpdate,
) {
	t.Helper()

	if got.Exchange != want.Exchange {
		t.Errorf(
			"Exchange: got %q; want %q",
			got.Exchange,
			want.Exchange,
		)
	}

	if got.Pair != want.Pair {
		t.Errorf(
			"Pair: got %q; want %q",
			got.Pair,
			want.Pair,
		)
	}

	if got.Price != want.Price {
		t.Errorf(
			"Price: got %v; want %v",
			got.Price,
			want.Price,
		)
	}

	if !got.Timestamp.Equal(want.Timestamp) {
		t.Errorf(
			"Timestamp: got %v; want %v",
			got.Timestamp,
			want.Timestamp,
		)
	}
}

func setupRepository(t *testing.T) (
	context.Context,
	context.CancelFunc,
	*repository,
	*pgxpool.Pool,
) {
	t.Helper()
	databaseURL := os.Getenv("TEST_DATABASE_URL")

	if databaseURL == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}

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

	return ctx, cancel, repo, pool
}

func TestRepository_History_Limit(t *testing.T) {
	ctx, cancel, repo, pool := setupRepository(t)
	defer cancel()

	t.Cleanup(func() {
		pool.Close()
	})
	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"TRUNCATE TABLE price_updates RESTART IDENTITY;",
		)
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
		{Exchange: "exchange1", Pair: "BTCUSDT", Price: 100, Timestamp: baseTime},
		{Exchange: "exchange1", Pair: "BTCUSDT", Price: 101, Timestamp: baseTime.Add(time.Second)},
		{Exchange: "exchange1", Pair: "BTCUSDT", Price: 102, Timestamp: baseTime.Add(2 * time.Second)},
		{Exchange: "exchange1", Pair: "BTCUSDT", Price: 103, Timestamp: baseTime.Add(3 * time.Second)},
		{Exchange: "exchange1", Pair: "BTCUSDT", Price: 104, Timestamp: baseTime.Add(4 * time.Second)},
	}

	for _, update := range updates {
		if _, err := pool.Exec(
			ctx,
			`INSERT INTO price_updates (exchange, pair, price, event_time)
			 VALUES ($1, $2, $3, $4);`,
			update.Exchange,
			update.Pair,
			update.Price,
			update.Timestamp,
		); err != nil {
			t.Fatal(err)
		}
	}

	got, err := repo.History(
		ctx,
		"exchange1",
		"BTCUSDT",
		baseTime,
		baseTime.Add(4*time.Second),
		2,
		0,
	)
	if err != nil {
		t.Fatal(err)
	}

	expected := []domain.PriceUpdate{
		updates[0],
		updates[1],
	}

	if len(got) != len(expected) {
		t.Fatalf("got %d updates; want %d", len(got), len(expected))
	}

	for i := range expected {
		assertPriceUpdateEqual(t, got[i], expected[i])
	}
}

func TestRepository_History_Offset(t *testing.T) {
	ctx, cancel, repo, pool := setupRepository(t)
	defer cancel()

	t.Cleanup(func() {
		pool.Close()
	})
	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"TRUNCATE TABLE price_updates RESTART IDENTITY;",
		)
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
		{Exchange: "exchange1", Pair: "BTCUSDT", Price: 100, Timestamp: baseTime},
		{Exchange: "exchange1", Pair: "BTCUSDT", Price: 101, Timestamp: baseTime.Add(time.Second)},
		{Exchange: "exchange1", Pair: "BTCUSDT", Price: 102, Timestamp: baseTime.Add(2 * time.Second)},
		{Exchange: "exchange1", Pair: "BTCUSDT", Price: 103, Timestamp: baseTime.Add(3 * time.Second)},
		{Exchange: "exchange1", Pair: "BTCUSDT", Price: 104, Timestamp: baseTime.Add(4 * time.Second)},
	}

	for _, update := range updates {
		if _, err := pool.Exec(
			ctx,
			`INSERT INTO price_updates (exchange, pair, price, event_time)
			 VALUES ($1, $2, $3, $4);`,
			update.Exchange,
			update.Pair,
			update.Price,
			update.Timestamp,
		); err != nil {
			t.Fatal(err)
		}
	}

	got, err := repo.History(
		ctx,
		"exchange1",
		"BTCUSDT",
		baseTime,
		baseTime.Add(4*time.Second),
		2,
		2,
	)
	if err != nil {
		t.Fatal(err)
	}

	expected := []domain.PriceUpdate{
		updates[2],
		updates[3],
	}

	if len(got) != len(expected) {
		t.Fatalf("got %d updates; want %d", len(got), len(expected))
	}

	for i := range expected {
		assertPriceUpdateEqual(t, got[i], expected[i])
	}
}

func TestRepository_History(t *testing.T) {

	ctx, cancel, repo, pool := setupRepository(t)
	defer cancel()
	t.Cleanup(func() {
		pool.Close()
	})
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
			Timestamp: baseTime.Add(time.Second),
		},
		{
			Exchange:  "exchange1",
			Pair:      "BTCUSDT",
			Price:     100102,
			Timestamp: baseTime,
		},
		{
			Exchange:  "exchange1",
			Pair:      "BTCUSDT",
			Price:     100100,
			Timestamp: baseTime.Add(2 * time.Second),
		},
	}

	for _, update := range updates {
		if _, err := pool.Exec(
			ctx,
			`INSERT INTO price_updates (exchange, pair, price, event_time)
			VALUES ($1, $2, $3, $4);`,
			update.Exchange,
			update.Pair,
			update.Price,
			update.Timestamp,
		); err != nil {
			t.Fatal(err)
		}
	}

	from := baseTime.Add(-time.Second)
	to := baseTime.Add(3 * time.Second)
	limit := 100
	offset := 0

	resUpdates, err := repo.History(ctx, updates[0].Exchange, updates[0].Pair, from, to, limit, offset)
	if err != nil {
		t.Fatal(err)
	}

	expected := []domain.PriceUpdate{
		updates[1],
		updates[0],
		updates[2],
	}

	if len(resUpdates) != len(expected) {
		t.Fatalf(
			"got %d updates; want %d",
			len(resUpdates),
			len(expected),
		)
	}

	for i := range expected {
		assertPriceUpdateEqual(
			t,
			resUpdates[i],
			expected[i],
		)
	}

}

func TestRepository_History_FiltersByMarket(t *testing.T) {
	ctx, cancel, repo, pool := setupRepository(t)
	defer cancel()
	t.Cleanup(func() {
		pool.Close()
	})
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

	for _, update := range updates {
		if _, err := pool.Exec(
			ctx,
			`INSERT INTO price_updates (exchange, pair, price, event_time)
			VALUES ($1, $2, $3, $4);`,
			update.Exchange,
			update.Pair,
			update.Price,
			update.Timestamp,
		); err != nil {
			t.Fatal(err)
		}
	}

	from := baseTime.Add(-time.Second)
	to := baseTime.Add(3 * time.Second)
	limit := 100
	offset := 0

	resUpdates, err := repo.History(ctx, updates[0].Exchange, updates[0].Pair, from, to, limit, offset)
	if err != nil {
		t.Fatal(err)
	}

	if len(resUpdates) != 1 {
		t.Fatalf(
			"got %d updates; want 1",
			len(resUpdates),
		)
	}

	assertPriceUpdateEqual(
		t,
		resUpdates[0],
		updates[0],
	)
}

func TestRepository_History_FiltersByPeriod(t *testing.T) {
	ctx, cancel, repo, pool := setupRepository(t)
	defer cancel()
	t.Cleanup(func() {
		pool.Close()
	})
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
	before := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     100,
		Timestamp: baseTime.Add(-time.Second),
	}

	inside1 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     101,
		Timestamp: baseTime,
	}

	inside2 := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     102,
		Timestamp: baseTime.Add(time.Second),
	}

	after := domain.PriceUpdate{
		Exchange:  "exchange1",
		Pair:      "BTCUSDT",
		Price:     103,
		Timestamp: baseTime.Add(2 * time.Second),
	}

	updates := make([]domain.PriceUpdate, 0, 4)
	updates = append(updates, before, inside1, inside2, after)

	for _, update := range updates {

		if _, err := pool.Exec(
			ctx,
			`INSERT INTO price_updates (exchange, pair, price, event_time)
			VALUES ($1, $2, $3, $4);`,
			update.Exchange,
			update.Pair,
			update.Price,
			update.Timestamp,
		); err != nil {
			t.Fatal(err)
		}
	}

	from := baseTime
	to := baseTime.Add(time.Second)
	limit := 100
	offset := 0

	resUpdates, err := repo.History(ctx, updates[0].Exchange, updates[0].Pair, from, to, limit, offset)
	if err != nil {
		t.Fatal(err)
	}

	expected := []domain.PriceUpdate{
		inside1,
		inside2,
	}

	if len(resUpdates) != len(expected) {
		t.Fatalf(
			"got %d updates; want %d",
			len(resUpdates),
			len(expected),
		)
	}

	for i := range expected {
		assertPriceUpdateEqual(
			t,
			resUpdates[i],
			expected[i],
		)
	}
}

func TestRepository_History_Empty(t *testing.T) {
	ctx, cancel, repo, pool := setupRepository(t)
	defer cancel()
	t.Cleanup(func() {
		pool.Close()
	})
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), "TRUNCATE TABLE price_updates RESTART IDENTITY;")
		if err != nil {
			t.Errorf("cleanup database: %v", err)
		}
	})

	from := time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	limit := 100
	offset := 0

	resUpdates, err := repo.History(ctx, "exchange1", "BTCUSDT", from, to, limit, offset)
	if err != nil {
		t.Fatalf("History returned error: %v", err)
	}

	if len(resUpdates) != 0 {
		t.Fatalf(
			"got %d updates; want 0",
			len(resUpdates),
		)
	}
}

func TestRepository_WriteBatch(t *testing.T) {
	ctx, cancel, repo, pool := setupRepository(t)
	defer cancel()
	t.Cleanup(func() {
		pool.Close()
	})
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

	if err := repo.WriteBatch(ctx, updates); err != nil {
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
	ctx, cancel, repo, pool := setupRepository(t)
	defer cancel()
	t.Cleanup(func() {
		pool.Close()
	})

	if err := repo.WriteBatch(ctx, nil); err != nil {
		t.Fatal(err)
	}

	var count int
	if err := pool.QueryRow(
		ctx,
		`SELECT COUNT(*) FROM price_updates;`,
	).Scan(&count); err != nil {
		t.Fatal(err)
	}

	if count != 0 {
		t.Fatalf("got %d rows; want 0", count)
	}

}
