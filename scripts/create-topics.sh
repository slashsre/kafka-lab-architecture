#!/usr/bin/env bash
# Crea los topics del laboratorio. Idempotente gracias a --if-not-exists.
# Uso: ./scripts/create-topics.sh   (con el cluster ya levantado)
set -euo pipefail

BOOTSTRAP="kafka1:9092"

kt() {
  docker exec kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" "$@"
}

echo "== orders: 6 particiones, RF=3, min.insync.replicas=2, retención 7 días"
kt --create --if-not-exists --topic orders \
  --partitions 6 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=604800000

echo "== payments-compacted: log compactado (última versión por clave)"
kt --create --if-not-exists --topic payments-compacted \
  --partitions 3 --replication-factor 3 \
  --config cleanup.policy=compact \
  --config min.insync.replicas=2

echo "== orders-dlq: dead letter queue para mensajes que no se pueden procesar"
kt --create --if-not-exists --topic orders-dlq \
  --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2

echo "== single-partition-demo: 1 partición, para demostrar orden total y cuellos de botella"
kt --create --if-not-exists --topic single-partition-demo \
  --partitions 1 --replication-factor 3 \
  --config min.insync.replicas=2

echo "== Topics existentes:"
kt --list
