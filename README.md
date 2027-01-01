# Kafka Architecture Lab

Laboratorio local de Kafka para practicar conceptos de arquitectura, producers, consumers, topics, particiones, replicación y fallos.

Hay dos formas de levantar el cluster, con los mismos puertos y los mismos scripts Python:

- **Docker Compose** (este README): 3 contenedores KRaft. Lo más rápido para aprender Kafka.
- **Kubernetes + Strimzi** ([strimzi/README.md](strimzi/README.md)): 3 brokers en kind gestionados por el operador Strimzi. Para practicar operación de Kafka en Kubernetes.

## Estructura

```
kafka-lab-architecture/
├── docker-compose.yml          # modo 1: 3 brokers KRaft + Kafka UI
├── scripts/
│   ├── create-topics.sh        # crea topics con distintas configuraciones
│   ├── producer.py             # producer con claves, acks e idempotencia
│   └── consumer.py             # consumer con commit manual y rebalanceo
├── docs/
│   ├── 1-conceptos.md          # definiciones completas
│   ├── 2-fallos-y-experimentos.md  # fallos reproducibles paso a paso
│   ├── 3-preguntas-entrevista.md
│   └── 4-strimzi.md            # Kafka en Kubernetes: operador, CRDs, experimentos
├── strimzi/                    # modo 2: el mismo lab en Kubernetes (kind) con Strimzi
│   ├── README.md               # guía de instalación y arquitectura
│   ├── kind-config.yaml        # 1 control-plane + 3 workers (zone-a/b/c)
│   ├── manifests/              # Kafka, KafkaNodePool, KafkaTopics, Kafka UI
│   ├── scripts/                # up.sh, down.sh, kafka-cli.sh
│   ├── troubleshooting/        # 12 averías (break.sh), reset, triage, RUNBOOK, SOLUCIONES
│   └── migration/              # lab ZooKeeper -> KRaft y upgrades hasta Kafka 4.3
├── requirements.txt
├── SECURITY.md
├── .github/                    # Dependabot
└── .vscode/                    # extensiones y ajustes recomendados
```

## Requisitos

- Docker Desktop (o Docker Engine + Compose v2), con al menos 6 GB de RAM asignada.
- Python 3.10+ (para los scripts).
- VS Code con las extensiones de `.vscode/extensions.json`.

## Puesta en marcha

```bash
# 1. Levantar el cluster (3 brokers + UI)
docker compose up -d

# 2. Esperar a que estén healthy
docker compose ps

# 3. Crear los topics
./scripts/create-topics.sh

# 4. Entorno Python
python3 -m venv .venv
source .venv/bin/activate        # En Windows: .venv\Scripts\activate
pip install -r requirements.txt

# 5. Enviar y consumir
python scripts/producer.py --topic orders --count 20
python scripts/consumer.py --topic orders --group orders-workers

# 6. UI web
open http://localhost:8080
```

## Puertos

| Servicio  | Dirección                          |
|-----------|------------------------------------|
| kafka1    | `localhost:19092`                  |
| kafka2    | `localhost:29092`                  |
| kafka3    | `localhost:39092`                  |
| Kafka UI  | `http://localhost:8080`            |

## Parar y limpiar

```bash
docker compose stop      # para los contenedores, conserva datos
docker compose start     # los vuelve a levantar con los mismos datos
docker compose down      # elimina contenedores (se pierden datos)
```

## Orden recomendado de estudio

1. Leer `docs/1-conceptos.md`.
2. Producir y consumir con los scripts; observar particiones y offsets en la UI.
3. Ejecutar los experimentos de `docs/2-fallos-y-experimentos.md` en orden.
4. Leer `docs/3-preguntas-entrevista.md`.
5. Levantar la versión Strimzi (`strimzi/README.md`) y hacer los experimentos de `docs/4-strimzi.md`.
6. Practicar troubleshooting (`strimzi/troubleshooting/`) y la migración ZooKeeper → KRaft (`strimzi/migration/`).
