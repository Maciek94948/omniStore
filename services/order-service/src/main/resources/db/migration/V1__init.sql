CREATE TABLE orders (
  id UUID PRIMARY KEY, user_id VARCHAR(64) NOT NULL, idempotency_key UUID NOT NULL,
  status VARCHAR(32) NOT NULL, total NUMERIC(12,2) NOT NULL CHECK (total >= 0),
  version BIGINT NOT NULL DEFAULT 0, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (user_id, idempotency_key));
CREATE TABLE order_items (
  id BIGSERIAL PRIMARY KEY, order_id UUID NOT NULL REFERENCES orders(id), sku VARCHAR(64) NOT NULL,
  quantity INT NOT NULL CHECK (quantity > 0), unit_price NUMERIC(12,2) NOT NULL);
CREATE TABLE outbox_events (
  id UUID PRIMARY KEY, topic VARCHAR(100) NOT NULL, message_key VARCHAR(64) NOT NULL,
  type VARCHAR(100) NOT NULL, payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(), sent_at TIMESTAMPTZ);
CREATE INDEX idx_outbox_unsent ON outbox_events (created_at) WHERE sent_at IS NULL;
CREATE TABLE processed_events (event_id UUID PRIMARY KEY, processed_at TIMESTAMPTZ NOT NULL DEFAULT now());
