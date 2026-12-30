#!/usr/bin/env bash
set -euo pipefail
create() {
  local topic="$1"; shift
  kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic "$topic" --partitions 6 --replication-factor 1 "$@"
}
create catalog-state --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.1
for t in order-events inventory-commands inventory-events payment-commands payment-events; do
  create "$t" --config retention.ms=604800000
done
