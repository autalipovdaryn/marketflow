CREATE TABLE price_updates (
    id          BIGSERIAL PRIMARY KEY,
    exchange    TEXT NOT NULL,
    pair        TEXT NOT NULL,
    price       DOUBLE PRECISION NOT NULL,
    event_time  TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_price_updates_market_time
ON price_updates (exchange, pair, event_time DESC);