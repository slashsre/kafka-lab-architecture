# 1. Conceptos de Kafka

Guía de referencia. Cada sección define el concepto, su función y el detalle que suele preguntarse.

---

## 1.1 Arquitectura

### Cluster
Conjunto de brokers que cooperan para almacenar y servir datos. Un cluster de producción suele tener al menos 3 brokers repartidos en distintas zonas de disponibilidad.

### Broker
Servidor Kafka. Recibe escrituras de producers, guarda los datos en disco (en logs) y sirve lecturas a consumers. Cada broker tiene un `broker.id` (aquí `node.id`).

### Controller y KRaft
- **Controller**: nodo que gestiona metadatos del cluster (qué topics existen, qué partición tiene qué líder, quién está vivo).
- **KRaft** (Kafka Raft): consenso basado en Raft integrado en Kafka. Reemplazó a **ZooKeeper** (producción desde Kafka 3.3; ZooKeeper eliminado en Kafka 4.0).
- **Controller quorum**: conjunto de nodos controller que votan con Raft. Con N controllers toleras `(N-1)/2` fallos. Por eso se usan 3 o 5.
- **Modo combinado**: un nodo es broker y controller a la vez (lo que usa este lab). En producción grande se separan.
- **Metadata log** (`__cluster_metadata`): log interno donde el quorum persiste los cambios de metadatos.

### Bootstrap servers
Lista de brokers a los que el cliente se conecta para descubrir el resto del cluster. No hace falta listar todos, pero sí varios por si uno está caído.

### Listeners y advertised listeners
- `listeners`: en qué interfaces y puertos escucha el broker.
- `advertised.listeners`: la dirección que el broker le comunica a los clientes. Si está mal configurada, el cliente conecta al bootstrap pero luego no alcanza al líder (error típico en Docker).
- `listener.security.protocol.map`: asocia nombres de listener con protocolo (PLAINTEXT, SSL, SASL_SSL...).

---

## 1.2 Topics, particiones y logs

### Topic
Categoría o canal con nombre donde se publican eventos. Es lógico: físicamente se reparte en particiones.

### Partición
Unidad de paralelismo y de orden. Cada partición es un **log append-only** ordenado. Propiedades clave:
- El orden se garantiza **solo dentro de una partición**, nunca entre particiones.
- Más particiones = más paralelismo de consumo (máximo: un consumer por partición dentro de un grupo).
- Las particiones no se pueden reducir, solo aumentar. Al aumentarlas cambia la asignación `hash(key) % N`, lo que rompe la localidad de claves existentes.

### Offset
Número secuencial e inmutable que identifica cada mensaje dentro de una partición. Empieza en 0. El offset es por partición, no global.

### Log end offset (LEO) y high watermark (HW)
- **LEO**: offset del siguiente mensaje que se escribirá en el log de un broker.
- **HW**: offset hasta el que todos los réplicas in-sync tienen el dato. Los consumers solo leen hasta el HW.

### Segmento
Un log se divide en segmentos (archivos) por `segment.bytes` o `segment.ms`. La retención y la compactación operan sobre segmentos cerrados.

### Retención
- `retention.ms` / `retention.bytes`: los datos se borran pasado el tiempo o tamaño. Borrar es por segmento, no por mensaje.
- Un consumer que pide un offset ya borrado recibe `OffsetOutOfRange` y aplica `auto.offset.reset`.

### Compactación (`cleanup.policy=compact`)
Conserva al menos el último valor de cada clave. Útil para estado (tabla de cambios, changelog). Los mensajes con valor `null` son **tombstones** que eliminan la clave tras un tiempo (`delete.retention.ms`).

### Política `delete` vs `compact`
- `delete` (por defecto): log de eventos, expira por tiempo/tamaño.
- `compact`: estado actual por clave.
- Ambas pueden combinarse: `cleanup.policy=compact,delete`.

### Configuración por topic
Se sobreescriben defaults del broker con `--config`. Ejemplos del lab: `min.insync.replicas`, `retention.ms`, `cleanup.policy`.

### Topics internos
- `__consumer_offsets`: guarda los offsets commiteados por los grupos.
- `__transaction_state`: estado de transacciones.
- `__cluster_metadata`: metadatos del quorum KRaft.

---

## 1.3 Replicación

### Replication factor (RF)
Número de copias de cada partición. RF=3 significa un líder y dos followers.

### Líder y followers
Cada partición tiene exactamente un **líder** que atiende todas las lecturas y escrituras. Los **followers** replican el log del líder. (Desde Kafka 2.4 se pueden leer de followers con `rack-aware` / `fetch-from-follower`.)

### ISR (In-Sync Replicas)
Conjunto de réplicas que están "al día" con el líder. Un follower sale del ISR si no pide datos en `replica.lag.time.max.ms` (30s por defecto) o va demasiado atrasado.

### min.insync.replicas (min ISR)
Número mínimo de réplicas en el ISR para aceptar una escritura con `acks=all`. Si el ISR baja de ese número, el broker responde `NOT_ENOUGH_REPLICAS`. Es el mecanismo que evita escribir en un estado donde no hay redundancia suficiente.

Combinación típica: `RF=3`, `min.insync.replicas=2`, `acks=all` → toleras la caída de un broker sin perder datos confirmados ni dejar de escribir.

### Elección de líder
Cuando el líder cae, el controller elige nuevo líder entre los miembros del ISR.

### Unclean leader election (`unclean.leader.election.enable`)
Permite elegir líder fuera del ISR. Mejora disponibilidad a costa de **posible pérdida de datos**. Por defecto `false` (en este lab también).

### Rack awareness
Reparte réplicas entre racks o zonas (`broker.rack`) para tolerar la caída de una zona entera.

---

## 1.4 Productores

### Key
Clave opcional del mensaje. Determina la partición: por defecto `hash(key) % numPartitions` (murmur2). Mismo key → misma partición → orden garantizado para esa clave.

Sin key, el producer reparte en batches (sticky partitioner desde Kafka 2.4).

### Partitioner
Lógica que decide la partición. Se puede personalizar (por ejemplo, para hot keys o para enviar a una partición fija).

### Acks
Cuánta confirmación espera el producer del broker:

| `acks` | Significado | Riesgo |
|--------|-------------|--------|
| `0`    | No espera confirmación | Pérdida silenciosa |
| `1`    | Confirma el líder al escribir en su log | Se pierde si el líder cae antes de replicar |
| `all` (`-1`) | Confirma cuando todo el ISR (≥ min ISR) tiene el dato | Mayor latencia, máxima durabilidad |

### Retries y timeouts
- `retries`: reintentos ante errores transitorios (`NOT_LEADER_OR_FOLLOWER`, timeouts de red).
- `delivery.timeout.ms`: tiempo total máximo desde `produce()` hasta éxito o fallo (incluye reintentos).
- `request.timeout.ms`: timeout por request individual.
- `max.in.flight.requests.per.connection`: peticiones en vuelo a la vez. Sin idempotencia, valores > 1 pueden **reordenar** mensajes al reintentar.

### Idempotencia (`enable.idempotence=true`)
Cada producer recibe un **PID** y cada mensaje por partición un **número de secuencia**. El broker descarta duplicados por reintentos. Garantiza escritura exactly-once **por partición y sesión de producer**. Requiere `acks=all` y `max.in.flight ≤ 5`. Desde Kafka 3.0 está activada por defecto.

### Transacciones (`transactional.id`)
Permiten escribir en varios topics/particiones de forma atómica (todo o nada) y commitear offsets junto con la escritura. El `transactional.id` identifica al producer lógico entre reinicios y sirve para **fencing** (un producer zombi con el mismo id es expulsado).

### Batching, linger y compresión
- `batch.size`: tamaño máximo de un batch por partición.
- `linger.ms`: tiempo que espera para llenar el batch. Más linger = más throughput y más latencia.
- `compression.type`: `gzip`, `snappy`, `lz4`, `zstd`. Comprime batches completos.

### Callback de entrega
`produce()` es asíncrono. El resultado real llega al callback (`on_delivery`) tras `poll()` o `flush()`. Un error ahí no se ve si nadie llama a `poll`/`flush`.

### Tamaño máximo
`message.max.bytes` en el broker y `max.request.size` en el producer (1 MB por defecto). Un mensaje mayor da `RecordTooLargeException`.

---

## 1.5 Consumidores

### Consumer group
Conjunto de consumers con el mismo `group.id`. Kafka asigna cada partición a **un único consumer del grupo**. Así se escala horizontalmente. Grupos distintos leen el mismo topic de forma independiente.

- Más consumers que particiones = consumers ociosos.
- Menos consumers que particiones = algunos consumers leen varias particiones.

### Group coordinator
Broker responsable de un grupo. Gestiona membresía, heartbeats y offsets del grupo.

### Offsets commit
El grupo guarda en `__consumer_offsets` el último offset procesado por partición.
- **Auto commit** (`enable.auto.commit=true`): commit periódico (`auto.commit.interval.ms`). Puede commitear antes de procesar → pérdida, o después → duplicados.
- **Commit manual**: commit explícito tras procesar. Base de at-least-once.

### auto.offset.reset
Qué hacer si no hay offset commiteado o está fuera de rango: `earliest`, `latest`, `none`.

### Rebalanceo
Redistribución de particiones entre consumers. Ocurre al unirse o salir un consumer, al cambiar la suscripción o al expulsar uno por timeout.

- **Eager** (por defecto histórico): revoca todas las particiones y reasigna. Hay parada global del grupo ("stop the world").
- **Cooperative** (`cooperative-sticky`): reasigna solo las particiones que cambian de dueño. Menos interrupción.
- **Static membership** (`group.instance.id`): un consumer que reinicia rápido conserva su asignación sin disparar rebalanceo.
- **KIP-848** (protocolo de consumer nuevo, Kafka 4.0 GA): el coordinador calcula la asignación, sin que el cliente participe en la fase de sync. Menos rebalanceos.

### Timeouts de consumer
- `session.timeout.ms` y `heartbeat.interval.ms`: detección de caídas por heartbeat. Si expira la sesión, el consumer sale del grupo.
- `max.poll.interval.ms`: tiempo máximo entre dos `poll()`. Si el procesamiento tarda más, el consumer se considera colgado y se expulsa → rebalanceo y `CommitFailedException` si intenta commitear.
- `max.poll.records`: cuántos registros devuelve cada `poll()`. Reducirlo acorta el tiempo entre polls.

### Lag
Diferencia entre el LEO del topic (o HW) y el último offset commiteado del grupo, por partición. Es la métrica operativa más importante de un consumer.

### Pausar y reanudar
`pause()` / `resume()` permiten parar la lectura de particiones (útil para backpressure) sin salir del grupo.

---

## 1.6 Semánticas de entrega

| Garantía | Cómo se consigue | Cuándo usarla |
|----------|------------------|---------------|
| **At-most-once** | Commit antes de procesar, sin reintentos | Métricas, logs donde se puede perder algo |
| **At-least-once** | Procesar y luego commitear; producer con `acks=all` y reintentos | Caso más común. Exige consumidores idempotentes |
| **Exactly-once** | Producer idempotente + transacciones + consumer `read_committed` + offsets en la misma transacción (consume-transform-produce) | Pipelines Kafka → Kafka (Kafka Streams). Fuera de Kafka no es "mágico": el efecto externo sigue requiriendo idempotencia |

**Puntos clave:**
- Exactly-once en Kafka es exactly-once *dentro de Kafka*. Con una base de datos externa hay que diseñar idempotencia (clave natural, upsert, tabla de deduplicación) o usar outbox pattern.
- `isolation.level=read_committed` hace que el consumer ignore mensajes de transacciones abortadas.

---

## 1.7 Orden

- Orden garantizado **dentro de una partición**.
- Orden por clave = mismo key → misma partición, y el producer debe mantener orden (idempotencia o `max.in.flight=1`).
- Orden global del topic = solo con una partición (cuello de botella).
- Reintentos con `max.in.flight > 1` y sin idempotencia pueden reordenar.

---

## 1.8 Ecosistema

- **Schema Registry (Confluent / Apicurio)**: almacena esquemas Avro, Protobuf o JSON Schema y valida compatibilidad (BACKWARD, FORWARD, FULL). Evita romper consumidores al cambiar el formato.
- **Kafka Connect**: framework para integrar Kafka con sistemas externos mediante *source* y *sink connectors* (Debezium para CDC, JDBC, S3...).
- **Kafka Streams**: librería para procesamiento de flujos (joins, ventanas, agregaciones) con estado local respaldado por topics changelog.
- **ksqlDB**: SQL sobre streams de Kafka.
- **MirrorMaker 2**: replicación entre clusters (DR, multi-región).
- **Dead letter queue (DLQ)**: topic donde se envían mensajes que no se pueden procesar tras N reintentos, para no bloquear la partición.
- **Retry topics**: patrón de topics de reintento con delay para no bloquear el flujo principal.

---

## 1.9 Seguridad (resumen)

- **TLS** para cifrado en tránsito (`SSL` o `SASL_SSL`).
- **SASL** para autenticación: PLAIN, SCRAM-SHA-512, OAUTHBEARER, GSSAPI (Kerberos).
- **ACLs** (`kafka-acls.sh`) para autorización por topic, grupo y operación.
- **mTLS** para autenticación por certificado de cliente.
- Cifrado en reposo: responsabilidad del disco o del proveedor cloud.

---

## 1.10 Métricas y operación clave

- **Under-replicated partitions**: particiones con réplicas fuera del ISR. Debe ser 0 en estado sano.
- **Offline partitions**: particiones sin líder. Crítico.
- **Consumer lag**: retraso por grupo y partición.
- **Request latency** (produce/fetch) y **bytes in/out** por broker.
- **Active controller count**: debe ser exactamente 1.
- **ISR shrink / expand rate**: indicador de inestabilidad de red o disco.
- **Disk usage** y **GC pause**: causas frecuentes de problemas.

---

## 1.11 Glosario rápido

| Término | Definición corta |
|---------|------------------|
| Record / message | Par clave-valor + headers + timestamp, almacenado con offset |
| Headers | Metadatos clave-valor opcionales del registro (trazabilidad, versión) |
| Timestamp | Creation time o log append time (`message.timestamp.type`) |
| Leader epoch | Número que identifica el mandato de liderazgo; evita truncados incorrectos |
| Fencing | Impedir que un producer/consumer obsoleto siga escribiendo |
| Tombstone | Mensaje con valor null que marca borrado en topics compactados |
| Quota | Límite de throughput por cliente o usuario |
| Share group | Nuevo modelo de consumo tipo cola (KIP-932, en evolución) |
