"""Producer de ejemplo con confluent-kafka.

Demuestra: claves (partitioner por hash de key), acks, idempotencia,
y el callback de entrega (delivery report).

Uso:
    python scripts/producer.py --topic orders --count 20
    python scripts/producer.py --topic orders --acks 1        # idempotencia se desactiva
"""
import argparse
import json
import time
import uuid

from confluent_kafka import Producer

DEFAULT_BOOTSTRAP = "localhost:19092,localhost:29092,localhost:39092"


def on_delivery(err, msg):
    # Se ejecuta en el hilo de poll()/flush(), no en el de produce().
    if err is not None:
        print(f"[FALLO] key={msg.key()} error={err}")
    else:
        print(
            f"[OK] topic={msg.topic()} partition={msg.partition()} "
            f"offset={msg.offset()} key={msg.key().decode()}"
        )


def main():
    parser = argparse.ArgumentParser(description="Producer de órdenes de ejemplo")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--customers", type=int, default=4,
                        help="Número de claves distintas (customer-0..N-1)")
    parser.add_argument("--acks", default="all", choices=["0", "1", "all"])
    args = parser.parse_args()

    # Idempotencia exige acks=all. Con acks=1 la desactivamos explícitamente.
    idempotent = args.acks == "all"

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": args.acks,
        "enable.idempotence": idempotent,
        "linger.ms": 5,                 # agrupa mensajes en batches
        "compression.type": "lz4",
        "delivery.timeout.ms": 30000,   # tiempo total para reintentar antes de fallar
    })

    print(f"Enviando {args.count} mensajes a '{args.topic}' "
          f"(acks={args.acks}, idempotence={idempotent})")

    for i in range(args.count):
        key = f"customer-{i % args.customers}"   # misma key -> misma partición
        value = json.dumps({
            "order_id": str(uuid.uuid4()),
            "seq": i,
            "ts": time.time(),
        })
        producer.produce(args.topic, key=key, value=value, on_delivery=on_delivery)
        producer.poll(0)  # sirve callbacks pendientes sin bloquear

    remaining = producer.flush(30)
    if remaining:
        print(f"[AVISO] {remaining} mensajes sin confirmar tras flush")


if __name__ == "__main__":
    main()
