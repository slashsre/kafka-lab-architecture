#!/usr/bin/env bash
# Foto del estado del lab de migración: operador, versiones, estado de metadatos,
# pods, CRDs, tráfico y lag. Ejecútalo antes y después de cada fase.
#
# Uso: ./strimzi/migration/scripts/status.sh
#      watch -n 10 ./strimzi/migration/scripts/status.sh      # seguimiento continuo
set -uo pipefail

CTX="kind-kafka-mig"
NS="kafka"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
k() { command kubectl --context "$CTX" -n "$NS" "$@"; }
j() { k get kafka mig -o jsonpath="$1" 2>/dev/null; }

echo "== Operador:   $(k get deploy strimzi-cluster-operator -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null)"
echo "== CRD kafkas: servidas=$(command kubectl --context "$CTX" get crd kafkas.kafka.strimzi.io -o jsonpath='{.spec.versions[*].name}' 2>/dev/null)  almacenadas=$(command kubectl --context "$CTX" get crd kafkas.kafka.strimzi.io -o jsonpath='{.status.storedVersions}' 2>/dev/null)"
echo "== Kafka mig:  apiVersion=$(j '{.apiVersion}')  spec.version=$(j '{.spec.kafka.version}')  status.kafkaVersion=$(j '{.status.kafkaVersion}')"
echo "               metadataVersion spec=$(j '{.spec.kafka.metadataVersion}') status=$(j '{.status.kafkaMetadataVersion}')"
echo "               METADATA STATE=$(j '{.status.kafkaMetadataState}')  anotación kraft=$(j '{.metadata.annotations.strimzi\.io/kraft}')  zookeeper en spec=$( [[ -n "$(j '{.spec.zookeeper}')" ]] && echo sí || echo no)"
echo "== Conditions:"
j '{range .status.conditions[*]}   {.type}={.status} {.reason} {.message}{"\n"}{end}'
echo "== Node pools:"
k get kafkanodepool -o custom-columns='NAME:.metadata.name,ROLES:.spec.roles,REPLICAS:.spec.replicas,NODE_IDS:.status.nodeIds' 2>/dev/null
echo "== Pods:"
k get pods -o custom-columns='NAME:.metadata.name,STATUS:.status.phase,READY:.status.containerStatuses[0].ready,RESTARTS:.status.containerStatuses[0].restartCount,IMAGE:.spec.containers[0].image' 2>/dev/null
echo "== Topics / usuarios:"
k get kafkatopic,kafkauser 2>/dev/null
echo "== Tráfico (última línea del producer):"
echo "   $(k logs deploy/traffic-producer --tail=1 2>/dev/null)"
errs="$(k logs deploy/traffic-producer --since=5m 2>/dev/null | grep -ciE 'error|exception' || true)"
cerrs="$(k logs deploy/traffic-consumer --since=5m 2>/dev/null | grep -ciE 'error|exception' || true)"
echo "   errores en los últimos 5 min: producer=$errs consumer=$cerrs"
echo "== Lag del grupo orders-consumers:"
"$HERE/scripts/kafka-cli.sh" kafka-consumer-groups.sh --describe --group orders-consumers 2>/dev/null \
  | awk '$6 ~ /^[0-9]+$/ {lag+=$6; n++} END{printf "   lag total=%d en %d particiones\n", lag, n}'
