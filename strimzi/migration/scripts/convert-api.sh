#!/usr/bin/env bash
# Envoltorio de la herramienta oficial de conversión de la API v1beta2 -> v1
# (Strimzi v1-api-conversion). Requiere Java 17+.
#
# Uso:
#   ./strimzi/migration/scripts/convert-api.sh convert-file --file strimzi/migration/manifests/00-kafka-zk.yaml --in-place
#   ./strimzi/migration/scripts/convert-api.sh convert-resource --namespace kafka
#   ./strimzi/migration/scripts/convert-api.sh crd-upgrade
#
# La herramienta usa el contexto ACTIVO del kubeconfig. Por seguridad, este
# script se niega a ejecutarse si el contexto activo no es kind-kafka-mig.
set -euo pipefail

TOOL_VER="${TOOL_VER:-0.50.0}"
CTX="kind-kafka-mig"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CACHE="$HERE/.cache"
DIR="$CACHE/v1-api-conversion-$TOOL_VER"

[[ $# -ge 1 ]] || { sed -n '2,11p' "$0"; exit 1; }

current="$(command kubectl config current-context 2>/dev/null || true)"
if [[ "$1" != "convert-file" && "$current" != "$CTX" ]]; then
  echo "El contexto activo es '${current:-<ninguno>}', no '$CTX'. Me niego a convertir recursos ahí."
  echo "Ejecuta: kubectl config use-context $CTX"
  exit 1
fi
command -v java >/dev/null || { echo "Hace falta Java 17+ (o usa el Job del README de la herramienta)"; exit 1; }

if [[ ! -x "$DIR/bin/v1-api-conversion.sh" ]]; then
  mkdir -p "$CACHE"
  echo "== Descargando herramienta de conversión $TOOL_VER"
  curl -fsSL -o "$CACHE/conv.tgz" \
    "https://github.com/strimzi/strimzi-kafka-operator/releases/download/$TOOL_VER/strimzi-v1-api-conversion-$TOOL_VER.tar.gz"
  tar xzf "$CACHE/conv.tgz" -C "$CACHE"
  rm -f "$CACHE/conv.tgz"
fi

exec "$DIR/bin/v1-api-conversion.sh" "$@"
