CREATE TABLE stock (sku VARCHAR(64) PRIMARY KEY, available INT NOT NULL CHECK (available >= 0));
CREATE TABLE reservations (order_id UUID PRIMARY KEY, status VARCHAR(16) NOT NULL);
CREATE TABLE reservation_items (order_id UUID NOT NULL REFERENCES reservations, sku VARCHAR(64) NOT NULL REFERENCES stock,
  quantity INT NOT NULL CHECK (quantity > 0), PRIMARY KEY (order_id, sku));
-- tymczasowe dane testowe
INSERT INTO stock VALUES ('MOUSE-1', 10), ('LAPTOP-1', 5);
CREATE TABLE outbox_events (
  id UUID PRIMARY KEY, topic VARCHAR(100) NOT NULL, message_key VARCHAR(64) NOT NULL,
  type VARCHAR(100) NOT NULL, payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(), sent_at TIMESTAMPTZ);
CREATE INDEX idx_outbox_unsent ON outbox_events (created_at) WHERE sent_at IS NULL;
CREATE TABLE processed_events (event_id UUID PRIMARY KEY, processed_at TIMESTAMPTZ NOT NULL DEFAULT now());
