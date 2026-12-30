CREATE TABLE payments (order_id UUID PRIMARY KEY, amount NUMERIC(12,2) NOT NULL, status VARCHAR(16) NOT NULL);
CREATE TABLE outbox_events (
  id UUID PRIMARY KEY, topic VARCHAR(100) NOT NULL, message_key VARCHAR(64) NOT NULL,
  type VARCHAR(100) NOT NULL, payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(), sent_at TIMESTAMPTZ);
CREATE INDEX idx_outbox_unsent ON outbox_events (created_at) WHERE sent_at IS NULL;
