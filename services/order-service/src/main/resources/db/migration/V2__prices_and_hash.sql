ALTER TABLE orders ADD COLUMN request_hash CHAR(64) NOT NULL;
CREATE TABLE product_prices (sku VARCHAR(64) PRIMARY KEY, price NUMERIC(12,2) NOT NULL CHECK (price >= 0));
-- tymczasowe dane testowe, docelowo tabele zasila konsument catalog-state
INSERT INTO product_prices VALUES ('LAPTOP-1', 4500.00), ('MOUSE-1', 99.90);
