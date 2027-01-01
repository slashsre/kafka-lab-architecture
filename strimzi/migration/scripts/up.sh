#!/usr/bin/env bash
# Fase 0 del lab de migración: cluster "heredado" con ZooKeeper.
#   kind "kafka-mig" + Strimzi 0.45.1 + Kafka 3.9.1 (ZooKeeper) + topic, usuario SCRAM y tráfico.
#
# Uso: ./strimzi/migration/scripts/up.sh
#      KIND_NODE_IMAGE=kindest/node:v1.32.11 ./strimzi/migration/scripts/up.sh   # otra versión de k8s
set -euo pipefail

CTX="kind-kafka-mig"
NS="kafka"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
k() { command kubectl --context "$CTX" -n "$NS" "$@"; }

echo "== Cluster kind kafka-mig"
if kind get clusters | grep -qx kafka-mig; then
  echo "   ya existe, se reutiliza"
else
  kind create cluster --config "$HERE/kind-config.yaml" ${KIND_NODE_IMAGE:+--image "$KIND_NODE_IMAGE"} --wait 120s
fi
command kubectl config use-context "$CTX" >/dev/null
command kubectl --context "$CTX" create namespace "$NS" --dry-run=client -o yaml | command kubectl --context "$CTX" apply -f - >/dev/null

echo "== Strimzi 0.45.1 (última versión con ZooKeeper)"
"$HERE/scripts/install-operator.sh" 0.45.1

echo "== Kafka 3.9.1 con ZooKeeper"
k apply -f "$HERE/manifests/01-broker-pool.yaml"
k apply -f "$HERE/manifests/00-kafka-zk.yaml"
k wait kafka/mig --for=condition=Ready --timeout=600s

echo "== Topic, usuario SCRAM con ACLs y tráfico"
k apply -f "$HERE/manifests/02-topics-users.yaml"
k wait kafkatopic/orders kafkauser/orders-app --for=condition=Ready --timeout=180s
k apply -f "$HERE/manifests/03-traffic.yaml"
k rollout status deploy/traffic-producer deploy/traffic-consumer --timeout=180s 2>/dev/null \
  || { k rollout status deploy/traffic-producer --timeout=180s; k rollout status deploy/traffic-consumer --timeout=180s; }

"$HERE/scripts/status.sh"
cat <<EOF

Fase 0 lista: cluster ZooKeeper con tráfico.
Siguiente: guarda la línea base con ./strimzi/migration/scripts/baseline.sh before
y sigue strimzi/migration/README.md desde la fase 1.
EOF
