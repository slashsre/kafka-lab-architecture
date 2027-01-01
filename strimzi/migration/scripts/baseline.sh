#!/usr/bin/env bash
# Captura (o compara) una línea base de metadatos: topics, configs, ACLs,
# usuarios SCRAM y offsets de consumer groups.
# Es la prueba de que la migración/upgrade no ha perdido nada.
#
# Uso:
#   ./strimzi/migration/scripts/baseline.sh before          # antes de migrar
#   ./strimzi/migration/scripts/baseline.sh after-kraft     # después de una fase
#   ./strimzi/migration/scripts/baseline.sh diff before after-kraft
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="$HERE/.cache/baseline"
KCLI="$HERE/scripts/kafka-cli.sh"
mkdir -p "$OUT"

if [[ "${1:-}" == "diff" ]]; then
  a="$OUT/${2:?falta nombre A}"; b="$OUT/${3:?falta nombre B}"
  for f in topics.txt topic-configs.txt acls.txt scram-users.txt; do
    echo "== $f"
    diff -u "$a/$f" "$b/$f" && echo "   idéntico"
  done
  echo "== offsets (los offsets crecen con el tráfico; lo que importa es que no bajen)"
  join <(sort "$a/offsets.txt") <(sort "$b/offsets.txt") \
    | awk '{ if ($3 < $2) {print "   !! " $1 " retrocedió: " $2 " -> " $3; bad=1} } END{ if (!bad) print "   ningún offset ha retrocedido" }'
  exit 0
fi

name="${1:?Uso: $0 <nombre> | diff <A> <B>}"
dir="$OUT/$name"; mkdir -p "$dir"

# Topics: nombre, TopicId, particiones, RF (sin líderes ni ISR, que cambian con los rolls).
# El TopicId debe sobrevivir a la migración: si cambia, el topic se ha recreado.
"$KCLI" kafka-topics.sh --describe --exclude-internal \
  | awk '/PartitionCount/ {print $2, $4, $6, $8}' | sort > "$dir/topics.txt"
"$KCLI" kafka-configs.sh --describe --entity-type topics --entity-name orders \
  | awk '/^ / {print $1}' | sort > "$dir/topic-configs.txt"
"$KCLI" kafka-acls.sh --list | grep -E 'User:|ResourcePattern' | sed 's/^ *//' | sort > "$dir/acls.txt"
"$KCLI" kafka-configs.sh --describe --entity-type users \
  | sed -E 's/iterations=[0-9]+//' | sort > "$dir/scram-users.txt"
# Offsets commiteados por partición del grupo de la app
"$KCLI" kafka-consumer-groups.sh --describe --group orders-consumers \
  | awk '$4 ~ /^[0-9]+$/ {print $2 "-" $3, $4}' | sort > "$dir/offsets.txt"

echo "Línea base '$name' guardada en $dir:"
wc -l "$dir"/*.txt | sed 's|'"$dir"'/||'
