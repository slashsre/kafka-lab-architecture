"""Consumer de ejemplo con confluent-kafka y commit manual de offsets.

Demuestra: consumer groups, commit después de procesar (at-least-once),
y cómo un procesamiento lento provoca rebalanceo.

Uso:
    python scripts/consumer.py --topic orders --group orders-workers
    python scripts/consumer.py --topic orders --group orders-workers --sleep 2
    python scripts/consumer.py --topic orders --group orders-workers --max-poll-ms 10000 --sleep 15
"""
import argparse

from confluent_kafka import Consumer, KafkaError

DEFAULT_BOOTSTRAP = "localhost:19092,localhost:29092,localhost:39092"


def main():
    parser = argparse.ArgumentParser(description="Consumer de órdenes de ejemplo")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--group", default="orders-workers")
    parser.add_argument("--sleep", type=float, default=0.0,
                        help="Segundos de procesamiento simulado por mensaje")
    parser.add_argument("--max-poll-ms", type=int, default=300000,
                        help="max.poll.interval.ms (bájalo para provocar expulsiones)")
    parser.add_argument("--static-id", default=None,
                        help="group.instance.id para static membership (evita rebalanceos por reinicio)")
    args = parser.parse_args()

    conf = {
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "auto.offset.reset": "earliest",   # qué hacer si no hay offset commiteado
        "enable.auto.commit": False,       # commit manual: at-least-once
        "max.poll.interval.ms": args.max_poll_ms,
        "session.timeout.ms": 10000,
        "partition.assignment.strategy": "cooperative-sticky",
    }
    if args.static_id:
        conf["group.instance.id"] = args.static_id

    consumer = Consumer(conf)
    consumer.subscribe([args.topic])
    print(f"Escuchando '{args.topic}' en grupo '{args.group}'. Ctrl+C para salir.")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[ERROR] {msg.error()}")
                continue

            print(
                f"partition={msg.partition()} offset={msg.offset()} "
                f"key={msg.key().decode() if msg.key() else None} "
                f"value={msg.value().decode()}"
            )

            # Procesamiento simulado. Si tarda más que max.poll.interval.ms,
            # el broker expulsa al consumer del grupo y hay rebalanceo.
            if args.sleep:
                import time
                time.sleep(args.sleep)

            # Commit DESPUÉS de procesar. Si el proceso muere antes, el mensaje
            # se reprocesará (duplicado). Por eso el procesamiento debe ser idempotente.
            consumer.commit(message=msg, asynchronous=False)
    except KeyboardInterrupt:
        print("Parando consumer...")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
