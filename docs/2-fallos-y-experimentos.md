# 2. Fallos y experimentos

Cada experimento indica: **objetivo**, **pasos**, **resultado esperado** y **lección**. Ejecútalos en orden: los primeros son base para los siguientes.

Alias útiles (en tu shell):

```bash
K="docker exec -i kafka1 /opt/kafka/bin"
BS="kafka1:9092"
```

Comandos base dentro del contenedor:

```bash
# Describir topic (líder, réplicas, ISR por partición)
docker exec kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic orders

# Estado de un consumer group (offsets, lag, miembros)
docker exec kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka1:9092 --describe --group orders-workers

# Listar grupos
docker exec kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka1:9092 --list

# Consola de producer con clave
docker exec -it kafka1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka1:9092 \
  --topic orders --property parse.key=true --property key.separator=:

# Consola de consumer mostrando clave, partición y offset
docker exec -it kafka1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka1:9092 \
  --topic orders --from-beginning \
  --property print.key=true --property print.partition=true --property print.offset=true

# Ver configuración de un topic
docker exec kafka1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type topics --entity-name orders --describe
```

---

## E1. Caída de un broker (líder incluido)

**Objetivo:** ver failover automático y que el cluster sigue escribiendo.

**Pasos:**
1. `./scripts/create-topics.sh`
2. `docker exec kafka1 ... --describe --topic orders` y anota qué broker es `Leader` en cada partición.
3. En una terminal: `python scripts/producer.py --topic orders --count 500`
4. Durante la ejecución: `docker stop kafka1`
5. Vuelve a describir el topic.
6. `docker start kafka1`, y espera a que se recupere: las particiones vuelven a tener kafka1 en el ISR (no necesariamente como líder).

**Resultado esperado:** el controller elige nuevo líder dentro del ISR. El producer puede ver errores transitorios (`NOT_LEADER_OR_FOLLOWER`) que reintenta. Al final no debería haber mensajes fallidos.

**Lección:** la disponibilidad depende de RF y de min ISR, no de un broker concreto. Un leader election tarda segundos; durante ese tiempo hay latencia.

---

## E2. NOT_ENOUGH_REPLICAS (min ISR violado)

**Objetivo:** entender el trade-off entre disponibilidad y durabilidad.

**Pasos:**
1. Para dos brokers: `docker stop kafka2 kafka3`.
2. Ejecuta `python scripts/producer.py --topic orders --count 5 --acks all`.
3. Ejecuta otra vez con `--acks 1`.

**Resultado esperado:**
- Con `acks=all` los mensajes fallan con `NOT_ENOUGH_REPLICAS` (o `NOT_ENOUGH_REPLICAS_AFTER_APPEND`). El sistema **prefiere rechazar** antes que perder redundancia.
- Con `acks=1` los mensajes se aceptan, pero solo viven en un broker. Si ese cae, se pierden.

**Lección:** `min.insync.replicas=2` + `acks=all` es la combinación que protege la durabilidad. Pregunta típica: *"¿qué pasa si el ISR baja de min ISR?"*

Limpieza: `docker start kafka2 kafka3`.

---

## E3. Pérdida de datos con acks=1

**Objetivo:** reproducir conceptualmente la pérdida.

**Pasos:**
1. Identifica el líder de una partición de `orders`.
2. Envía mensajes con `--acks 1`.
3. Justo tras la confirmación, detén el líder (`docker stop kafka1`) antes de que los followers repliquen. Es difícil de cronometrar a mano; alternativa más fiable: pausar los followers con `docker pause kafka2 kafka3` mientras produces, luego `docker stop` al líder y después `docker unpause`.

**Resultado esperado:** el producer recibió confirmación, pero al elegir nuevo líder (que no tenía esos mensajes) los datos se pierden. Un consumer no los verá nunca.

**Lección:** `acks=1` confirma durabilidad parcial. Es la respuesta a *"¿por qué acks=all si es más lento?"*

Limpieza: `docker unpause kafka2 kafka3; docker start kafka1`.

---

## E4. Duplicados sin idempotencia

**Objetivo:** ver que los reintentos generan duplicados si el producer no es idempotente.

**Pasos:**
1. Modifica temporalmente `producer.py` para usar `enable.idempotence: False` y `retries` alto, o crea un producer manual con esa config.
2. Durante el envío, provoca un timeout de red: `docker pause kafka1` durante 2-3 segundos, y vuelve a `docker unpause`.
3. Cuenta mensajes en el topic: `kafka-run-class.sh kafka.tools.GetOffsetShell --broker-list kafka1:9092 --topic orders`.

**Resultado esperado:** con idempotencia activada, ningún mensaje se duplica. Sin ella, el broker puede haber escrito el mensaje antes del timeout y el reintento lo escribe otra vez.

**Lección:** reintentos + at-least-once = posibles duplicados. Idempotencia del producer evita duplicados **por partición y sesión**, no duplicados de negocio entre sistemas.

---

## E5. Rebalanceo al caer un consumer

**Objetivo:** ver cómo se reparten particiones.

**Pasos:**
1. Terminal A: `python scripts/consumer.py --topic orders --group orders-workers`
2. Terminal B: `python scripts/consumer.py --topic orders --group orders-workers`
3. Describe el grupo: cada consumer tiene 3 de 6 particiones.
4. Termina el consumer B con Ctrl+C.
5. Describe el grupo otra vez.

**Resultado esperado:** el consumer A recibe las 6 particiones tras el rebalanceo.

**Lección:** el número de consumers activos está limitado por particiones. Compara con `--static-id` en uno de los consumers y repite el paso 4: no hay rebalanceo si reinicia dentro de `session.timeout.ms`.

---

## E6. Consumer lento: expulsión por max.poll.interval.ms

**Objetivo:** entender la diferencia entre heartbeat y poll.

**Pasos:**
1. `python scripts/consumer.py --topic orders --group slow --max-poll-ms 10000 --sleep 15`
2. Produce algunos mensajes: `python scripts/producer.py --topic orders --count 5`

**Resultado esperado:** el consumer procesa un mensaje, tarda 15 s en commitear, supera `max.poll.interval.ms` (10 s) y el grupo lo expulsa. Verás `CommitFailedException` o `member has been removed` según versión.

**Lección:** el heartbeat va en un hilo aparte y puede seguir vivo mientras el procesamiento está bloqueado. El límite de `max.poll.interval.ms` es el que detecta un consumer colgado de verdad. Soluciones: `max.poll.records` más bajo, procesamiento asíncrono con pause/resume, o aumentar el timeout.

---

## E7. Commit antes vs después de procesar

**Objetivo:** observar pérdida frente a duplicado.

**Pasos:**
1. Con el consumer actual (commit después de procesar), mata el proceso (Ctrl+C o `kill -9`) justo entre procesar y commitear (usa `--sleep 5` y mata durante el sleep).
2. Reinicia el consumer con el mismo grupo.

**Resultado esperado:** el mensaje aparece de nuevo (duplicado). Si cambiaras el orden (commit antes de procesar), el mensaje nunca se procesaría (pérdida).

**Lección:** at-least-once con procesamiento idempotente es el patrón estándar. Pregunta: *"¿cómo haces tu consumer idempotente?"* → deduplicación por `order_id`, upsert, o tabla de procesados en la misma transacción que el efecto.

---

## E8. Poison pill (mensaje envenenado)

**Objetivo:** ver por qué un mensaje que siempre falla bloquea una partición.

**Pasos:**
1. Produce un mensaje inválido en `orders`:
   ```bash
   docker exec -it kafka1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka1:9092 \
     --topic orders --property parse.key=true --property key.separator=:
   customer-0:esto-no-es-json
   ```
2. Consume con el script, que hace `json.loads` implícito en la lógica de negocio. Si no hay manejo de error, el consumer reintenta el mismo offset sin fin.

**Resultado esperado:** el consumer se queda atascado en ese offset; el lag crece.

**Lección:** solución: capturar la excepción, enviar a `orders-dlq` con metadatos (topic, partición, offset, error) y commitear para avanzar.

---

## E9. Retención y OffsetOutOfRange

**Objetivo:** entender que los datos caducan.

**Pasos:**
1. Crea un topic de prueba con retención corta:
   ```bash
   docker exec kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --create --topic short-retention \
     --partitions 1 --replication-factor 3 --config retention.ms=10000 --config segment.ms=10000
   ```
2. Produce 10 mensajes, espera 1-2 minutos, produce 10 más.
3. Consume desde un grupo nuevo con `--from-beginning`, y luego con un grupo que tenía offset commiteado antiguo.

**Resultado esperado:** los mensajes antiguos desaparecen. Un offset fuera de rango dispara `auto.offset.reset`.

**Lección:** la retención se aplica por segmento cerrado, por eso puede tardar más de lo configurado.

---

## E10. Cambiar el número de particiones rompe la localidad de claves

**Objetivo:** demostrar que `hash(key) % N` cambia al aumentar N.

**Pasos:**
1. Crea `orders-test` con 3 particiones. Produce con claves `customer-0..3` y anota en qué partición cae cada una (`print.partition=true`).
2. Aumenta a 6: `kafka-topics.sh --alter --topic orders-test --partitions 6`.
3. Produce otros mensajes con las mismas claves.

**Resultado esperado:** algunas claves caen ahora en particiones distintas. Los mensajes antiguos y nuevos de la misma clave ya no están en la misma partición, y el orden por clave se rompe durante la transición.

**Lección:** no aumentes particiones en topics con orden por clave sin plan de migración (o fija el número de particiones desde el diseño).

---

## E11. Hot partition

**Objetivo:** ver el desbalanceo por clave.

**Pasos:**
1. Ejecuta `python scripts/producer.py --topic orders --count 500 --customers 1`.
2. Describe el topic o revisa el `partition=` en el consumer.

**Resultado esperado:** toda la carga va a una sola partición. Los otros consumers del grupo están ociosos.

**Lección:** claves con cardinalidad baja o muy desigual (un cliente gigante, `null` mal usado, `country=ES`) crean hot partitions. Soluciones: clave más granular, clave compuesta, o salting con pérdida de orden.

---

## E12. Mensaje demasiado grande

**Objetivo:** ver el límite de tamaño.

**Pasos:** produce un mensaje de 2 MB con un script corto o con `kafka-producer-perf-test.sh` usando `--record-size 2000000`.

**Resultado esperado:** `RecordTooLargeException` o `MESSAGE_TOO_LARGE` según el caso.

**Lección:** límites: `message.max.bytes` (broker), `max.request.size` (producer), `fetch.max.bytes` (consumer). Los blobs grandes van a S3 con una referencia en Kafka (claim-check pattern).

---

## E13. Partición de red (split brain)

**Objetivo:** observar qué ocurre si un broker queda aislado.

**Pasos:**
1. `docker network disconnect kafka-architecture_kafka-net kafka3` (el nombre de la red puede ser distinto: revisa `docker network ls`).
2. Describe el topic desde kafka1.
3. Reconecta: `docker network connect kafka-architecture_kafka-net kafka3`.

**Resultado esperado:** kafka3 sale del ISR. El quorum KRaft sigue operativo con 2 de 3 controllers. Al reconectar, vuelve al ISR.

**Lección:** el quorum evita dos líderes del controller (no hay split brain de metadatos). La protección de datos la da min ISR + acks=all.

---

## E14. Pérdida de un controller

**Objetivo:** ver el quorum en acción.

**Pasos:**
1. `docker exec kafka1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka1:9092 describe --status`
2. `docker stop kafka2` (si era controller activo, se elige otro).
3. Repite el describe.

**Resultado esperado:** el quorum mantiene un líder con 2 de 3 votos. Con dos caídas el quorum pierde mayoría y no se pueden hacer cambios de metadatos.

**Lección:** pregunta típica: *"¿cuántos controllers necesitas y por qué impar?"*

---

## E15. Reset de offsets

**Objetivo:** reprocesar datos.

**Pasos:**
1. Para el consumer del grupo (el grupo debe estar inactivo).
2. Resetea:
   ```bash
   docker exec kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka1:9092 \
     --group orders-workers --topic orders --reset-offsets --to-earliest --execute
   ```
3. Arranca el consumer.

**Resultado esperado:** se reprocesan todos los mensajes retenidos.

**Lección:** reprocesar exige que el procesamiento sea idempotente. Y solo puedes reprocesar lo que aún no ha sido borrado por retención.

---

## Checklist de fallos conceptuales

| Fallo | Síntoma | Mitigación |
|-------|---------|-----------|
| Broker caído | Errores transitorios, failover | RF=3, min ISR=2 |
| ISR bajo min ISR | `NOT_ENOUGH_REPLICAS` | Monitorizar ISR, rack awareness |
| Pérdida por acks=1 | Datos confirmados desaparecen | `acks=all` + idempotencia |
| Duplicados | Mismo evento dos veces | Idempotencia producer + consumer idempotente |
| Consumer colgado | Expulsión, rebalanceo, `CommitFailedException` | Ajustar `max.poll.*`, procesamiento acotado |
| Rebalanceo en cascada | Lag en todo el grupo | Cooperative sticky, static membership |
| Poison pill | Partición atascada, lag creciente | DLQ + manejo de errores |
| Hot partition | Un consumer saturado | Clave más granular |
| Retención agresiva | `OffsetOutOfRange`, pérdida para consumers lentos | Retención acorde al lag máximo tolerable |
| Aumento de particiones | Orden por clave roto | Planificar número de particiones |
| Mensaje grande | `RecordTooLargeException` | Claim-check (S3 + referencia) |
| Disco lleno | Brokers caen | Alertas de uso, retención, cuotas |
| Unclean leader election | Pérdida silenciosa | Mantenerla deshabilitada |
| Schema incompatible | Consumers rotos tras deploy | Schema Registry con compatibilidad |
