#!/usr/bin/env bash
# Rompe el laboratorio Strimzi de forma controlada para practicar troubleshooting.
#
# Uso:
#   ./strimzi/troubleshooting/break.sh list       # lista escenarios (solo el título)
#   ./strimzi/troubleshooting/break.sh 04         # rompe el escenario 04
#   ./strimzi/troubleshooting/break.sh random     # rompe uno al azar SIN decirte cuál
#   ./strimzi/troubleshooting/break.sh reveal     # te dice cuál era (cuando te rindas)
#
# Después: lee el "ticket" en troubleshooting/README.md, diagnostica, arregla.
# Para volver al estado bueno: ./strimzi/troubleshooting/reset.sh
#
# Requiere el lab levantado con ./strimzi/scripts/up.sh.
set -euo pipefail

CTX="kind-kafka-lab"
NS="kafka"
STATE_FILE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/.last-scenario"
k() { command kubectl --context "$CTX" -n "$NS" "$@"; }

# Nodo k8s (= contenedor docker de kind) donde corre un pod
node_of() { k get pod "$1" -o jsonpath='{.spec.nodeName}'; }
# Imagen de Kafka que está usando el cluster (para lanzar clientes con la misma)
kafka_image() { k get pod kafka-lab-dual-role-0 -o jsonpath='{.spec.containers[0].image}'; }

title() {
  case "$1" in
    01) echo "Ticket: 'hemos subido la versión y el cluster no reconcilia'" ;;
    02) echo "Ticket: 'un broker no arranca tras un mantenimiento de nodos'" ;;
    03) echo "Ticket: 'tras ajustar memoria, un broker reinicia en bucle'" ;;
    04) echo "Ticket: 'desde fuera del cluster, parte de los mensajes dan timeout'" ;;
    05) echo "Ticket: 'hemos creado dos topics y ninguno existe'" ;;
    06) echo "Ticket: 'cambiamos la retención por defecto y no se aplica'" ;;
    07) echo "Ticket: 'los topics nuevos no se crean'" ;;
    08) echo "Ticket: 'un cambio de config lleva 10 minutos aplicándose'" ;;
    09) echo "Ticket: 'Kafka UI no muestra el cluster, Kafka funciona'" ;;
    10) echo "Ticket: 'escalamos los consumers a 3 y el throughput no mejora'" ;;
    11) echo "Ticket: 'nadie puede producir y kubectl get kafka da error'" ;;
    12) echo "Ticket: 'los mensajes desaparecen a los pocos segundos'" ;;
  esac
}

preflight() {
  command kubectl config get-contexts -o name | grep -qx "$CTX" \
    || { echo "No existe el contexto $CTX. Levanta el lab: ./strimzi/scripts/up.sh"; exit 1; }
  if [[ -f "$STATE_FILE" ]]; then
    echo "Ya hay un escenario roto activo. Ejecuta primero ./strimzi/troubleshooting/reset.sh"
    exit 1
  fi
}

# ---------------------------------------------------------------- escenarios

s01() { # versión de Kafka no soportada por el operador
  k patch kafka kafka-lab --type merge -p '{"spec":{"kafka":{"version":"4.1.1"}}}'
}

s02() { # nodo cordonado + pod borrado -> Pending (PV local + anti-affinity)
  local node; node="$(node_of kafka-lab-dual-role-1)"
  command kubectl --context "$CTX" cordon "$node"
  k delete pod kafka-lab-dual-role-1 --wait=false
}

s03() { # límite de memoria por debajo del heap -> OOMKilled; el roller se para en el primero
  k patch kafkanodepool dual-role --type merge -p '{
    "spec":{
      "resources":{"requests":{"memory":"400Mi","cpu":"250m"},"limits":{"memory":"400Mi"}},
      "jvmOptions":{"-Xms":"512m","-Xmx":"512m","-XX":{"AlwaysPreTouch":"true"}}
    }}'
}

s04() { # advertisedPort del broker 1 no coincide con el port mapping de kind
  k patch kafka kafka-lab --type json -p '[
    {"op":"replace","path":"/spec/kafka/listeners/1/configuration/brokers/1/advertisedPort","value":29093}
  ]'
}

s05() { # topic con label de cluster mal escrita + topic con más réplicas que brokers
  cat <<'EOF' | k apply -f -
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: invoices
  labels:
    strimzi.io/cluster: kafka-labs
    lab-scenario: "true"
spec:
  partitions: 3
  replicas: 3
---
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: invoices-audit
  labels:
    strimzi.io/cluster: kafka-lab
    lab-scenario: "true"
spec:
  partitions: 3
  replicas: 4
EOF
}

s06() { # reconciliación pausada (alguien la dejó puesta) + cambio que nunca se aplica
  k annotate kafka kafka-lab strimzi.io/pause-reconciliation="true" --overwrite
  sleep 5
  k patch kafka kafka-lab --type merge -p '{"spec":{"kafka":{"config":{"log.retention.ms":259200000}}}}'
}

s07() { # cluster operator a 0 réplicas y entity operator caído
  k scale deploy strimzi-cluster-operator --replicas=0
  k wait --for=delete pod -l name=strimzi-cluster-operator --timeout=60s || true
  k scale deploy kafka-lab-entity-operator --replicas=0
  cat <<'EOF' | k apply -f -
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: audit-log
  labels:
    strimzi.io/cluster: kafka-lab
    lab-scenario: "true"
spec:
  partitions: 3
  replicas: 3
EOF
}

s08() { # under-replicated + cambio que exige rolling update -> el roller se bloquea
  local node; node="$(node_of kafka-lab-dual-role-2)"
  docker pause "$node" >/dev/null
  sleep 40   # deja que el ISR se reduzca (replica.lag.time.max.ms = 30 s)
  k patch kafka kafka-lab --type merge -p '{"spec":{"kafka":{"config":{"queued.max.requests":600}}}}'
}

s09() { # NetworkPolicy generada por Strimzi que solo deja entrar a ciertos pods
  k patch kafka kafka-lab --type json -p '[
    {"op":"add","path":"/spec/kafka/listeners/0/networkPolicyPeers",
     "value":[{"podSelector":{"matchLabels":{"app":"kafka-clients"}}}]}
  ]'
  k rollout restart deploy kafka-ui
}

s10() { # hot partition: todos los mensajes con la misma clave
  local img; img="$(kafka_image)"
  cat <<EOF | k apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: invoice-loader
  labels: { lab-scenario: "true" }
spec:
  backoffLimit: 2
  template:
    metadata:
      labels: { lab-scenario: "true" }
    spec:
      restartPolicy: Never
      containers:
        - name: loader
          image: $img
          command: ["sh", "-c"]
          args:
            - >-
              seq 1 200000 | sed 's/^/tenant-42:invoice-/' |
              /opt/kafka/bin/kafka-console-producer.sh
              --bootstrap-server kafka-lab-kafka-bootstrap:9092 --topic orders
              --property parse.key=true --property key.separator=:
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: invoice-workers
  labels: { lab-scenario: "true" }
spec:
  replicas: 3
  selector:
    matchLabels: { app: invoice-workers }
  template:
    metadata:
      labels: { app: invoice-workers, lab-scenario: "true" }
    spec:
      containers:
        - name: worker
          image: $img
          command: ["sh", "-c"]
          args:
            - >-
              /opt/kafka/bin/kafka-console-consumer.sh
              --bootstrap-server kafka-lab-kafka-bootstrap:9092
              --topic orders --group invoice-workers > /dev/null
          resources:
            requests: { memory: 128Mi, cpu: 50m }
EOF
}

s11() { # dos de tres nodos caídos -> sin quórum KRaft y sin min ISR
  local n1 n2
  n1="$(node_of kafka-lab-dual-role-1)"; n2="$(node_of kafka-lab-dual-role-2)"
  docker pause "$n1" "$n2" >/dev/null
}

s12() { # retención de segundos en el topic orders
  k patch kafkatopic orders --type merge -p '{"spec":{"config":{"retention.ms":15000,"segment.ms":10000}}}'
}

# ------------------------------------------------------------------ main

cmd="${1:-}"
case "$cmd" in
  list)
    for id in 01 02 03 04 05 06 07 08 09 10 11 12; do echo "$id  $(title "$id")"; done ;;
  reveal)
    [[ -f "$STATE_FILE" ]] && echo "Escenario activo: $(cat "$STATE_FILE")" || echo "No hay escenario activo." ;;
  random|0[1-9]|1[0-2])
    preflight
    id="$cmd"
    if [[ "$cmd" == "random" ]]; then
      id="$(printf '%02d' $(( (RANDOM % 12) + 1 )))"
    fi
    log="$(mktemp)"
    # Silencioso si va bien (para no dar pistas); muestra la salida si falla.
    if ! "s$id" >"$log" 2>&1; then cat "$log"; rm -f "$log"; echo "Fallo al romper el escenario $id"; exit 1; fi
    rm -f "$log"
    echo "$id" > "$STATE_FILE"
    if [[ "$cmd" == "random" ]]; then
      echo "Escenario aleatorio activado. Algo se ha roto en el cluster."
      echo "Empieza por: kubectl get kafka,kafkanodepool,kafkatopic,pods -n kafka"
      echo "Si te rindes: $0 reveal"
    else
      echo "Escenario $id activado: $(title "$id")"
      echo "Enunciado completo en strimzi/troubleshooting/README.md"
    fi ;;
  *)
    sed -n '2,13p' "$0"; exit 1 ;;
esac
