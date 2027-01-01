#!/usr/bin/env bash
# Barrido de triaje del cluster Strimzi del lab (pasos 0-7 de RUNBOOK.md).
# Solo lee: no cambia nada. Marca cada comprobación como OK / !!.
#
# Uso: ./strimzi/troubleshooting/triage.sh
set -uo pipefail

CTX="${CTX:-kind-kafka-lab}"
NS="${NS:-kafka}"
CLUSTER="${CLUSTER:-kafka-lab}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KCLI="$HERE/../scripts/kafka-cli.sh"
k() { command kubectl --context "$CTX" -n "$NS" "$@"; }
# timeout de coreutils no viene en macOS; usamos el de kubectl/kafka donde se puede
kcli() { "$KCLI" "$@" 2>&1; }

ok()   { printf '  \033[32mOK\033[0m  %s\n' "$*"; }
bad()  { printf '  \033[31m!!\033[0m  %s\n' "$*"; PROBLEMS=$((PROBLEMS+1)); }
hdr()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
PROBLEMS=0

hdr "0. Contexto"
command kubectl config get-contexts -o name | grep -qx "$CTX" && ok "contexto $CTX existe" || { bad "no existe el contexto $CTX"; exit 1; }

hdr "2. Recursos Strimzi"
ready="$(k get kafka "$CLUSTER" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)"
[[ "$ready" == "True" ]] && ok "Kafka $CLUSTER Ready" || bad "Kafka $CLUSTER Ready=${ready:-<vacío>}"
while IFS='|' read -r t r m; do
  [[ -n "$t" ]] && bad "condición $t ($r): $m"
done < <(k get kafka "$CLUSTER" -o jsonpath='{range .status.conditions[*]}{.type}|{.reason}|{.message}{"\n"}{end}' 2>/dev/null | grep -v '^Ready|')
paused="$(k get kafka "$CLUSTER" -o jsonpath='{.metadata.annotations.strimzi\.io/pause-reconciliation}' 2>/dev/null)"
[[ "$paused" == "true" ]] && bad "reconciliación PAUSADA (strimzi.io/pause-reconciliation=true)" || ok "reconciliación no pausada"
while IFS='|' read -r n l s; do
  [[ -z "$n" ]] && continue
  if [[ "$l" != "$CLUSTER" ]]; then bad "KafkaTopic $n con label strimzi.io/cluster=$l (no es $CLUSTER)"
  elif [[ "$s" != "True" ]]; then bad "KafkaTopic $n Ready=${s:-<sin status>}"
  fi
done < <(k get kafkatopic -o jsonpath='{range .items[*]}{.metadata.name}|{.metadata.labels.strimzi\.io/cluster}|{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}')

hdr "3. Operadores"
for d in strimzi-cluster-operator "$CLUSTER-entity-operator"; do
  av="$(k get deploy "$d" -o jsonpath='{.status.availableReplicas}' 2>/dev/null)"
  want="$(k get deploy "$d" -o jsonpath='{.spec.replicas}' 2>/dev/null)"
  [[ "${av:-0}" -ge 1 ]] && ok "$d disponible ($av/$want)" || bad "$d NO disponible (${av:-0}/${want:-?})"
done

hdr "4. Kubernetes"
while read -r n st _; do
  [[ "$st" == "Ready" ]] && ok "nodo $n $st" || bad "nodo $n $st"
done < <(command kubectl --context "$CTX" get nodes --no-headers)
before=$PROBLEMS
while read -r n rd st rs _; do
  if [[ "$st" != "Running" && "$st" != "Completed" ]] || [[ "${rd%/*}" != "${rd#*/}" && "$st" == "Running" ]]; then
    bad "pod $n $rd $st (reinicios $rs)"
  fi
done < <(k get pods --no-headers)
[[ $PROBLEMS -eq $before ]] && ok "todos los pods Running y Ready"
warn="$(k get events --field-selector type=Warning --sort-by=.lastTimestamp 2>/dev/null | tail -5)"
[[ -z "$warn" ]] && ok "sin eventos Warning" || { bad "eventos Warning recientes:"; echo "$warn" | sed 's/^/      /'; }

hdr "5. Quórum KRaft"
q="$(kcli kafka-metadata-quorum.sh describe --status)"
if echo "$q" | grep -q LeaderId; then
  ok "quórum responde: $(echo "$q" | grep -E 'LeaderId|CurrentVoters' | tr -s ' ' | tr '\n' ' ')"
else
  bad "quórum no responde: $(echo "$q" | tail -2 | tr '\n' ' ')"
fi

hdr "6. Réplicas"
for f in unavailable-partitions under-min-isr-partitions under-replicated-partitions; do
  out="$(kcli kafka-topics.sh --describe --$f | grep -v '^$')"
  if [[ -z "$out" ]]; then ok "--$f: ninguna"
  else bad "--$f: $(echo "$out" | wc -l | tr -d ' ') particiones"; echo "$out" | head -5 | sed 's/^/      /'; fi
done

hdr "7. Consumer groups (lag total por grupo)"
for g in $(kcli kafka-consumer-groups.sh --list | grep -v -e '^$' -e 'Error'); do
  kcli kafka-consumer-groups.sh --describe --group "$g" \
    | awk -v g="$g" '$6 ~ /^[0-9]+$/ {lag+=$6; if ($6>max) {max=$6; p=$3}} END{printf "      %-25s lag=%d (máx %d en partición %s)\n", g, lag, max, p}'
done

hdr "Resumen"
[[ $PROBLEMS -eq 0 ]] && echo "  Sin problemas detectados. Si el ticket persiste, mira el paso 8 (red/clientes) del RUNBOOK." \
                      || echo "  $PROBLEMS problemas detectados. Sigue RUNBOOK.md desde el primero."
