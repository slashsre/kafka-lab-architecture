#!/usr/bin/env bash
# Ejecuta una herramienta de /opt/kafka/bin en un broker del lab de migración,
# por el listener plain (sin auth). Añade --bootstrap-server automáticamente.
#
# Uso:
#   ./strimzi/migration/scripts/kafka-cli.sh kafka-topics.sh --describe --topic orders
#   ./strimzi/migration/scripts/kafka-cli.sh kafka-acls.sh --list
#   ./strimzi/migration/scripts/kafka-cli.sh kafka-metadata-quorum.sh describe --status
#   ./strimzi/migration/scripts/kafka-cli.sh kafka-features.sh describe
set -euo pipefail

CTX="kind-kafka-mig"
NS="kafka"
[[ $# -ge 1 ]] || { sed -n '2,9p' "$0"; exit 1; }
TOOL="$1"; shift

POD="${POD:-$(command kubectl --context "$CTX" -n "$NS" get pods -l strimzi.io/cluster=mig,strimzi.io/pool-name=broker \
  -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' \
  | awk '$2=="True"{print $1; exit}')}"
[[ -n "$POD" ]] || { echo "No hay ningún broker Ready"; exit 1; }

TTY_FLAGS="-i"; [[ -t 0 && -t 1 ]] && TTY_FLAGS="-it"
exec command kubectl --context "$CTX" -n "$NS" exec $TTY_FLAGS "$POD" -c kafka -- \
  "/opt/kafka/bin/$TOOL" --bootstrap-server localhost:9092 "$@"
