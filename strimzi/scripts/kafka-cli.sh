#!/usr/bin/env bash
# Ejecuta una herramienta de /opt/kafka/bin dentro de un broker del cluster
# Strimzi. Añade --bootstrap-server automáticamente.
# Equivale al `docker exec kafka1 /opt/kafka/bin/...` del laboratorio Docker.
#
# Uso:
#   ./strimzi/scripts/kafka-cli.sh kafka-topics.sh --describe --topic orders
#   ./strimzi/scripts/kafka-cli.sh kafka-consumer-groups.sh --describe --group orders-workers
#   POD=kafka-lab-dual-role-2 ./strimzi/scripts/kafka-cli.sh kafka-topics.sh --list
#
# Por defecto usa el primer broker en estado Ready, así sigue funcionando
# cuando tiras un broker en los experimentos.
set -euo pipefail

NAMESPACE="kafka"
# Contexto fijo: nunca actúa sobre el contexto activo (que podría ser producción).
KCTX="kind-kafka-lab"
[[ $# -ge 1 ]] || { sed -n '2,12p' "$0"; exit 1; }

TOOL="$1"; shift

if [[ -z "${POD:-}" ]]; then
  POD="$(kubectl --context "$KCTX" -n "$NAMESPACE" get pods \
    -l strimzi.io/cluster=kafka-lab,strimzi.io/broker-role=true \
    -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' \
    | awk '$2=="True"{print $1; exit}')"
  [[ -n "$POD" ]] || { echo "No hay ningún broker Ready"; exit 1; }
fi

TTY_FLAGS="-i"
[[ -t 0 && -t 1 ]] && TTY_FLAGS="-it"

exec kubectl --context "$KCTX" -n "$NAMESPACE" exec $TTY_FLAGS "$POD" -c kafka -- \
  "/opt/kafka/bin/$TOOL" --bootstrap-server localhost:9092 "$@"
