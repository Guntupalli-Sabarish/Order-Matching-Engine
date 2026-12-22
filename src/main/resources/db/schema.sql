CREATE TABLE IF NOT EXISTS projector_checkpoint (
    id SMALLINT PRIMARY KEY,
    last_applied_seq BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO projector_checkpoint (id, last_applied_seq)
VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS orders (
    order_id BIGINT PRIMARY KEY,
    client_order_id VARCHAR(128) UNIQUE NOT NULL,
    symbol VARCHAR(32) NOT NULL,
    side VARCHAR(8) NOT NULL,
    order_type VARCHAR(8) NOT NULL,
    price BIGINT NOT NULL,
    original_qty BIGINT NOT NULL,
    filled_qty BIGINT NOT NULL,
    remaining_qty BIGINT NOT NULL,
    cancelled_qty BIGINT NOT NULL,
    status VARCHAR(24) NOT NULL,
    reject_reason TEXT,
    created_seq BIGINT NOT NULL,
    last_seq BIGINT NOT NULL,
    timestamp_ms BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS trades (
    trade_id BIGINT PRIMARY KEY,
    symbol VARCHAR(32) NOT NULL,
    price BIGINT NOT NULL,
    quantity BIGINT NOT NULL,
    buy_order_id BIGINT NOT NULL,
    buy_client_order_id VARCHAR(128) NOT NULL,
    sell_order_id BIGINT NOT NULL,
    sell_client_order_id VARCHAR(128) NOT NULL,
    aggressor_order_id BIGINT NOT NULL,
    aggressor_side VARCHAR(8) NOT NULL,
    seq BIGINT NOT NULL,
    timestamp_ms BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_trades_seq ON trades (seq);
CREATE INDEX IF NOT EXISTS idx_orders_symbol ON orders (symbol);
