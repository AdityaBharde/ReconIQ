#!/usr/bin/env bash
set -eu
for table in payments settlements ledger; do
  kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic "reconiq.$table" --partitions 3 --replication-factor 1 \
    --config retention.ms=604800000 --config cleanup.policy=delete
done
