#!/usr/bin/env bash
# Levanta el laboratorio Strimzi completo en kind:
#   1. cluster kind (1 control-plane + 3 workers)
#   2. operador Strimzi (Helm) en el namespace "kafka"
#   3. Kafka + KafkaNodePool + KafkaTopics + Kafka UI
#
# Uso: ./strimzi/scripts/up.sh      (desde la raíz del repo o desde cualquier sitio)
# Idempotente: si algo ya existe, lo reutiliza.
set -euo pipefail

STRIMZI_VERSION="${STRIMZI_VERSION:-1.2.0}"
CLUSTER_NAME="kafka-lab"
NAMESPACE="kafka"
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

for bin in kind kubectl helm docker; do
  command -v "$bin" >/dev/null || { echo "Falta '$bin' en el PATH"; exit 1; }
done

echo "== 1/4 Cluster kind '$CLUSTER_NAME'"
if kind get clusters | grep -qx "$CLUSTER_NAME"; then
  echo "   ya existe, se reutiliza"
else
  kind create cluster --config "$DIR/kind-config.yaml" --wait 120s
fi
kubectl config use-context "kind-$CLUSTER_NAME" >/dev/null
# Contexto explícito en cada comando, por si alguien cambia de contexto
# mientras corre el script (helm y kubectl lo leen del kubeconfig).
export HELM_KUBECONTEXT="kind-$CLUSTER_NAME"
kubectl() { command kubectl --context "kind-$CLUSTER_NAME" "$@"; }

echo "== 2/4 Operador Strimzi $STRIMZI_VERSION (Helm)"
helm upgrade --install strimzi-operator \
  oci://quay.io/strimzi-helm/strimzi-kafka-operator \
  --version "$STRIMZI_VERSION" \
  --namespace "$NAMESPACE" --create-namespace \
  --wait --timeout 5m

echo "== 3/4 Kafka cluster, node pool, topics y UI"
kubectl apply -f "$DIR/manifests/kafka-nodepool.yaml"
kubectl apply -f "$DIR/manifests/kafka.yaml"
echo "   esperando a que el Kafka esté Ready (puede tardar 3-5 min la primera vez)..."
kubectl -n "$NAMESPACE" wait kafka/kafka-lab --for=condition=Ready --timeout=600s

kubectl apply -f "$DIR/manifests/topics.yaml"
kubectl -n "$NAMESPACE" wait kafkatopic --all --for=condition=Ready --timeout=120s
kubectl apply -f "$DIR/manifests/kafka-ui.yaml"

echo "== 4/4 Estado"
kubectl -n "$NAMESPACE" get kafka,kafkanodepool,kafkatopic
kubectl -n "$NAMESPACE" get pods -o wide

cat <<EOF

Listo.
  Clientes desde el host: localhost:19092,localhost:29092,localhost:39092
  Kafka UI:               http://localhost:8080  (tarda ~30 s más en arrancar)
  CLI de Kafka:           ./strimzi/scripts/kafka-cli.sh kafka-topics.sh --describe --topic orders
EOF
