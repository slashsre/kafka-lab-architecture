#!/usr/bin/env bash
# Devuelve el laboratorio Strimzi al estado bueno, sea cual sea el escenario roto.
# Idempotente: se puede ejecutar aunque no haya nada roto.
#
# Uso: ./strimzi/troubleshooting/reset.sh
set -euo pipefail

CTX="kind-kafka-lab"
NS="kafka"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MANIFESTS="$HERE/../manifests"
k() { command kubectl --context "$CTX" -n "$NS" "$@"; }

echo "== Nodos: unpause y uncordon"
for node in $(docker ps -a --filter "name=^kafka-lab-" --format '{{.Names}}'); do
  if [[ "$(docker inspect -f '{{.State.Paused}}' "$node")" == "true" ]]; then
    docker unpause "$node" >/dev/null && echo "   unpause $node"
  fi
done
for node in $(command kubectl --context "$CTX" get nodes -o name); do
  command kubectl --context "$CTX" uncordon "$node" >/dev/null
done

echo "== Cluster Operator a 1 réplica"
k scale deploy strimzi-cluster-operator --replicas=1 >/dev/null
k rollout status deploy strimzi-cluster-operator --timeout=180s >/dev/null

echo "== Recursos creados por los escenarios"
k delete job,deploy,kafkatopic -l lab-scenario=true --ignore-not-found --wait=false >/dev/null

echo "== Recursos de Strimzi al estado de los manifiestos (replace, no apply)"
# replace sobrescribe el objeto entero: elimina campos y anotaciones añadidos
# con patch/annotate, cosa que kubectl apply no garantiza.
k replace -f "$MANIFESTS/kafka-nodepool.yaml" >/dev/null
k replace -f "$MANIFESTS/kafka.yaml" >/dev/null
k replace -f "$MANIFESTS/topics.yaml" >/dev/null
k apply -f "$MANIFESTS/kafka-ui.yaml" >/dev/null
k rollout restart deploy kafka-ui >/dev/null

echo "== Esperando a que todo esté Ready (hasta 10 min si hay rolling update)"
sleep 20   # da tiempo al operador a empezar a reconciliar; si no, wait ve el status viejo
k wait kafka/kafka-lab --for=condition=Ready --timeout=600s
k wait kafkatopic --all --for=condition=Ready --timeout=180s >/dev/null

rm -f "$HERE/.last-scenario"
k get kafka,kafkanodepool,kafkatopic
k get pods
echo "Lab restaurado."
