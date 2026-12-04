# Kafka Architecture Lab

Laboratorio local de Kafka para practicar conceptos de arquitectura, producers, consumers, topics, particiones, replicación y fallos.

## Estructura

```
kafka-architecture/
├── docker-compose.yml          # 3 brokers KRaft + Kafka UI
├── scripts/
│   ├── create-topics.sh        # crea topics con distintas configuraciones
│   ├── producer.py             # producer con claves, acks e idempotencia
│   └── consumer.py             # consumer con commit manual y rebalanceo
├── docs/
│   ├── 1-conceptos.md          # definiciones completas
│   └── 2-fallos-y-experimentos.md  # fallos reproducibles paso a paso
├── requirements.txt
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
