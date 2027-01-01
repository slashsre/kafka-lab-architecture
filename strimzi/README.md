# Laboratorio Kafka con Strimzi (Kubernetes)

El mismo laboratorio que `docker-compose.yml`, pero en Kubernetes local (kind) y gestionado por el operador [Strimzi](https://strimzi.io). Conceptos y experimentos: [docs/4-strimzi.md](../docs/4-strimzi.md).

## Arquitectura

```
kind cluster "kafka-lab"
├── control-plane        ← puertos del host 19092/29092/39092/9092/8080
├── worker  (zone-a) ── kafka-lab-dual-role-X   (broker + controller)
├── worker2 (zone-b) ── kafka-lab-dual-role-Y
└── worker3 (zone-c) ── kafka-lab-dual-role-Z

namespace kafka
├── strimzi-cluster-operator       (Helm, Strimzi 1.2.0)
├── Kafka kafka-lab                (Kafka 4.3.1, KRaft, RF=3, min ISR=2)
├── KafkaNodePool dual-role        (3 réplicas, PVC 5Gi, anti-affinity)
├── kafka-lab-entity-operator      (Topic + User Operator)
├── kafka-lab-kafka-exporter       (métricas de lag)
├── KafkaTopic x4                  (orders, payments-compacted, orders-dlq, single-partition-demo)
└── kafka-ui                       (http://localhost:8080)
```

## Ficheros

```
strimzi/
├── kind-config.yaml             # 1 control-plane + 3 workers con zonas y port mappings
├── manifests/
│   ├── kafka.yaml               # CR Kafka: listeners, rack, config, entity operator
│   ├── kafka-nodepool.yaml      # roles, réplicas, almacenamiento, recursos
│   ├── topics.yaml              # KafkaTopics (equivale a scripts/create-topics.sh)
│   └── kafka-ui.yaml            # Deployment + NodePort de Kafka UI
├── scripts/
│   ├── up.sh                    # crea todo
│   ├── down.sh                  # borra el cluster kind
│   └── kafka-cli.sh             # ejecuta /opt/kafka/bin/* dentro de un broker
├── troubleshooting/             # 12 averías provocables + runbook de descarte
│   ├── README.md                # tickets (solo síntomas) y metodología
│   ├── RUNBOOK.md               # plan de comandos para descartar causas
│   ├── SOLUCIONES.md            # diagnóstico, causa y arreglo de cada ticket
│   ├── break.sh / reset.sh      # rompe (o random) / restaura
│   └── triage.sh                # barrido de triaje automático (solo lectura)
└── migration/                   # lab aparte: ZooKeeper -> KRaft y upgrade a Kafka 4.3
    ├── README.md                # runbook por fases + escenarios de fallo + preguntas
    ├── manifests/               # cluster heredado v1beta2 (ZK, SCRAM, ACLs, tráfico)
    └── scripts/                 # up, status, baseline, install-operator, convert-api...
```

## Preparación de entrevista (troubleshooting)

1. Estudia [troubleshooting/RUNBOOK.md](troubleshooting/RUNBOOK.md) hasta que el orden de descarte te salga solo.
2. Practica con `./strimzi/troubleshooting/break.sh random` y 15 minutos de cronómetro, hablando en voz alta.
3. Haz la migración completa de [migration/README.md](migration/README.md) al menos una vez, incluido el rollback (fase 1b) y algún escenario M.

## Requisitos

- Docker Desktop con **al menos 6 GB de RAM** (mejor 8).
- `kind` ≥ 0.27 (Kubernetes ≥ 1.30), `kubectl` y `helm` ≥ 3.8 (`brew install kind kubectl helm`).
- Python con `requirements.txt` instalado (ver el README principal).
- **El laboratorio Docker apagado** (`docker compose stop`): usan los mismos puertos.

## Puesta en marcha

```bash
./strimzi/scripts/up.sh            # 4-6 min la primera vez (descarga imágenes)

# Mismos scripts que en el laboratorio Docker, sin cambios:
python scripts/producer.py --topic orders --count 20
python scripts/consumer.py --topic orders --group orders-workers

# CLI de Kafka
./strimzi/scripts/kafka-cli.sh kafka-topics.sh --describe --topic orders

# UI
open http://localhost:8080
```

> **Contexto de kubectl:** `up.sh` deja activo `kind-kafka-lab`, y los comandos `kubectl` de `docs/4-strimzi.md` dan por hecho ese contexto. Si cambias a otro (por ejemplo un cluster real), vuelve con `kubectl config use-context kind-kafka-lab` antes de hacer experimentos. `kafka-cli.sh` siempre usa `kind-kafka-lab`, tengas el contexto que tengas.

Otra versión de Strimzi: `STRIMZI_VERSION=1.1.0 ./strimzi/scripts/up.sh` (revisa que `spec.kafka.version` en `kafka.yaml` esté soportada por esa versión).

## Parar y limpiar

```bash
docker pause $(docker ps -q --filter name=kafka-lab-)     # congela el cluster, conserva datos
docker unpause $(docker ps -q --filter name=kafka-lab-)
./strimzi/scripts/down.sh                                 # borra todo
```

## Problemas habituales

| Síntoma | Causa probable |
|---------|----------------|
| `kind create cluster` falla con `port is already allocated` | El laboratorio Docker (o algo) usa 19092/29092/39092/9092/8080. |
| Pods de Kafka en `Pending` | Falta RAM en Docker Desktop, o un worker caído (anti-affinity exige uno por nodo). `kubectl -n kafka describe pod ...` |
| `Kafka` no llega a `Ready` | `kubectl -n kafka logs deploy/strimzi-cluster-operator` y `kubectl -n kafka describe kafka kafka-lab`. Revisa que la versión de Kafka esté soportada. |
| El producer conecta al bootstrap pero luego da timeout | El `advertisedHost/Port` no coincide con los port mappings de `kind-config.yaml`. |
