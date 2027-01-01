#!/usr/bin/env bash
# Instala o actualiza el Cluster Operator de Strimzi a una versión concreta
# usando el YAML oficial de la release (incluye CRDs, RBAC y Deployment).
#
# Uso: ./strimzi/migration/scripts/install-operator.sh 0.47.0
#
# Antes de aplicar hace las comprobaciones que harías en un upgrade real:
#   1. ¿La versión de Kafka que tengo está soportada por el operador nuevo?
#   2. ¿Sigo con ZooKeeper y el operador nuevo ya no lo soporta (>= 0.46)?
#   3. ¿Voy a >= 1.0 sin haber pasado las CRDs a v1 (crd-upgrade)?
# FORCE=1 se salta las comprobaciones, para reproducir los fallos a propósito.
set -euo pipefail

VER="${1:?Uso: $0 <version-strimzi>   (ej. 0.47.0)}"
CTX="kind-kafka-mig"
NS="kafka"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CACHE="$HERE/.cache"
k() { command kubectl --context "$CTX" -n "$NS" "$@"; }
mkdir -p "$CACHE"

SRC="$CACHE/strimzi-cluster-operator-$VER.yaml"
if [[ ! -s "$SRC" ]]; then
  echo "== Descargando strimzi-cluster-operator-$VER.yaml"
  curl -fsSL -o "$SRC" \
    "https://github.com/strimzi/strimzi-kafka-operator/releases/download/$VER/strimzi-cluster-operator-$VER.yaml"
fi
# El YAML oficial usa el namespace "myproject"
sed "s/namespace: myproject/namespace: $NS/" "$SRC" > "$CACHE/operator-$VER-$NS.yaml"

# Versiones de Kafka soportadas por el operador nuevo
SUPPORTED="$(awk '/STRIMZI_KAFKA_IMAGES/{f=1;next} f&&/value:/{next} f&&/^ *[0-9]+\.[0-9]+\.[0-9]+=/{gsub(/ /,"");split($0,a,"=");print a[1];next} f&&!/^ *[0-9]/{f=0}' \
  "$CACHE/operator-$VER-$NS.yaml" | sort -uV | tr '\n' ' ')"
echo "== Strimzi $VER soporta Kafka: $SUPPORTED"

major="${VER%%.*}"; minor="$(echo "$VER" | cut -d. -f2)"
fail=0
if k get kafka mig >/dev/null 2>&1; then
  CUR_KAFKA="$(k get kafka mig -o jsonpath='{.spec.kafka.version}')"
  STATE="$(k get kafka mig -o jsonpath='{.status.kafkaMetadataState}')"
  HAS_ZK="$(k get kafka mig -o jsonpath='{.spec.zookeeper.replicas}')"
  echo "== Cluster actual: Kafka $CUR_KAFKA, metadata state ${STATE:-?}, spec.zookeeper ${HAS_ZK:+presente}${HAS_ZK:-ausente}"

  if ! grep -qw -- "$CUR_KAFKA" <<<"$SUPPORTED"; then
    echo "!! Kafka $CUR_KAFKA NO está soportado por Strimzi $VER."
    echo "   Sube antes la versión de Kafka (con el operador actual) a una que soporten ambos."
    fail=1
  fi
  if [[ "$major" -ge 1 || "$minor" -ge 46 ]] && [[ "$STATE" != "KRaft" || -n "$HAS_ZK" ]]; then
    echo "!! Strimzi $VER no soporta ZooKeeper y el cluster no ha terminado la migración"
    echo "   (estado '$STATE', spec.zookeeper ${HAS_ZK:+presente}${HAS_ZK:-ausente}). Termina la migración con 0.45 primero."
    fail=1
  fi
fi
if [[ "$major" -ge 1 ]]; then
  stored="$(command kubectl --context "$CTX" get crd kafkas.kafka.strimzi.io -o jsonpath='{.status.storedVersions}' 2>/dev/null || true)"
  if [[ -n "$stored" && "$stored" != '["v1"]' ]]; then
    echo "!! Las CRDs tienen storedVersions=$stored. Strimzi >= 1.0 solo tiene la API v1."
    echo "   Antes: convierte los recursos y ejecuta 'convert-api.sh crd-upgrade' (fase 6)."
    fail=1
  fi
fi
if [[ "$fail" -eq 1 && "${FORCE:-0}" != "1" ]]; then
  echo "Abortado. (FORCE=1 para aplicarlo igualmente y ver qué pasa.)"
  exit 1
fi

echo "== Aplicando operador $VER (server-side apply: las CRDs son demasiado grandes para apply clásico)"
command kubectl --context "$CTX" apply --server-side --force-conflicts -f "$CACHE/operator-$VER-$NS.yaml" >/dev/null
k rollout status deploy/strimzi-cluster-operator --timeout=300s
k get deploy strimzi-cluster-operator -o jsonpath='{.spec.template.spec.containers[0].image}{"\n"}'
echo "Operador $VER instalado. El operador nuevo hará rolling update de los pods con sus imágenes."
echo "Sigue el progreso con: ./strimzi/migration/scripts/status.sh  (o kubectl -n kafka get pods -w)"
