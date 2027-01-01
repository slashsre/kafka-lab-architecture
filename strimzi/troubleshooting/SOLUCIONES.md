# Soluciones de los tickets

Cada solución tiene: **diagnóstico** (qué mirarías, en orden), **causa raíz**, **arreglo** y **qué decir en la entrevista**. Los mensajes de error exactos varían entre versiones: lo importante es dónde mirarlos.

`kafka-cli.sh` = `./strimzi/scripts/kafka-cli.sh`. Todos los `kubectl` asumen `-n kafka` y el contexto `kind-kafka-lab`.

---

## 01. Versión de Kafka no soportada

**Diagnóstico**
1. `kubectl get kafka` → `READY` no es `True`.
2. `kubectl describe kafka kafka-lab` → condición `NotReady` con un mensaje del tipo *Unsupported Kafka.spec.kafka.version: 4.1.1. Supported versions are: [4.2.0, 4.2.1, 4.3.0, 4.3.1]*.
3. `kubectl get kafka kafka-lab -o jsonpath='{.spec.kafka.version}'` → `4.1.1`.

**Causa raíz:** cada versión del operador soporta solo unas pocas versiones de Kafka. 4.1.x se eliminó en Strimzi 1.2. Además, pasar de 4.3.1 a 4.1.1 sería un *downgrade*.

**Arreglo:** volver a `version: 4.3.1` (`kubectl edit kafka kafka-lab` o aplicar el manifiesto). Si de verdad se quería cambiar de versión, hay que consultar la matriz de versiones soportadas del operador.

**En la entrevista:** el operador valida antes de tocar nada, así que el plano de datos no se ve afectado; solo se bloquea la reconciliación. Para comprobar qué versiones soporta un operador: `kubectl get deploy strimzi-cluster-operator -o yaml | grep -A10 STRIMZI_KAFKA_IMAGES`. Prevención: validar en CI los CRs contra la versión del operador.

---

## 02. Pod Pending tras mantenimiento de nodos

**Diagnóstico**
1. `kubectl get pods -o wide` → `kafka-lab-dual-role-1` en `Pending`.
2. `kubectl describe pod kafka-lab-dual-role-1` → en *Events*, `FailedScheduling` con algo como *0/4 nodes are available: 1 node(s) were unschedulable, 1 node(s) had untolerated taint (control-plane), 2 node(s) didn't match pod anti-affinity rules... volume node affinity conflict*.
3. `kubectl get nodes` → un worker en `Ready,SchedulingDisabled`.
4. `kubectl get pvc data-kafka-lab-dual-role-1 -o yaml` y su PV: tiene `nodeAffinity` al worker cordonado (`local-path`).

**Causa raíz:** el nodo se dejó *cordoned* tras el mantenimiento. El pod se reinició y no puede volver: su volumen es local a ese nodo, y la anti-affinity impide ponerlo junto a otro broker.

**Arreglo:** `kubectl uncordon <nodo>`. El pod se programa enseguida con sus datos.

**En la entrevista:**
- Con discos locales el broker **pertenece a su nodo**. Si el nodo muere de verdad, hay que borrar el PVC para que se cree uno nuevo en otro nodo, y el broker se reconstruye replicando desde los demás (puede tardar mucho con muchos datos).
- Para mantenimiento se usa `kubectl drain`. Strimzi crea un `PodDisruptionBudget` (`kubectl get pdb`) con `maxUnavailable: 1` por defecto, así un drain no desaloja dos brokers a la vez.
- Con discos de red (EBS) el pod podría moverse a otro nodo **de la misma zona**.

---

## 03. OOMKilled en un broker; el roller se detiene

**Diagnóstico**
1. `kubectl get pods` → un broker en `CrashLoopBackOff`; los otros dos `Running` con más antigüedad.
2. `kubectl describe pod <pod>` → `Last State: Terminated, Reason: OOMKilled, Exit Code: 137`.
3. `kubectl get kafkanodepool dual-role -o yaml` → `limits.memory: 400Mi` con `-Xmx512m` y `AlwaysPreTouch`.
4. `kubectl logs deploy/strimzi-cluster-operator | grep -i roll` → el operador espera a que el pod reiniciado esté listo antes de seguir con el siguiente.

**Causa raíz:** el límite del contenedor (400Mi) es menor que el heap (512m), y además la JVM necesita memoria fuera del heap (metaspace, threads, buffers directos, page cache no cuenta). `AlwaysPreTouch` hace que la JVM toque todo el heap al arrancar, así que el kernel la mata inmediatamente.

**Por qué solo uno:** el KafkaRoller reinicia **un broker cada vez** y espera a que el reiniciado esté sano. Como no lo está, no sigue: los otros dos quedan intactos y el cluster sigue sirviendo con 2 de 3 (min ISR = 2 se cumple).

**Arreglo:** restaurar recursos (`requests/limits` 1Gi/1.5Gi, `-Xmx512m`, sin `AlwaysPreTouch`). Regla práctica: heap ≈ 50-60 % del límite del contenedor, y el resto para la memoria nativa y el page cache.

**En la entrevista:** "¿Por qué no darle todo a la JVM?" → Kafka depende del **page cache del sistema** para leer y escribir rápido; un heap enorme le quita memoria al page cache. Habitualmente basta con un heap de 4-6 GB incluso en máquinas grandes.

---

## 04. advertisedPort incorrecto en un broker

**Diagnóstico**
1. `python scripts/producer.py --topic orders --count 30` → algunos `[OK]` y otros `[FALLO] ... timed out`. Los fallos son siempre de las mismas particiones.
2. `kafka-cli.sh kafka-topics.sh --describe --topic orders` → las particiones que fallan tienen **Leader: 1**.
3. `kubectl get kafka kafka-lab -o jsonpath='{.status.listeners}'` y `kubectl get kafka kafka-lab -o yaml` → en el listener `external`, el broker 1 anuncia `localhost:29093`.
4. `strimzi/kind-config.yaml` → el host solo expone `29092` para el broker 1.
5. Desde dentro del cluster todo va bien porque el listener `plain` no ha cambiado.

**Causa raíz:** el cliente se conecta al bootstrap y recibe los metadatos con la dirección **anunciada** de cada broker. El broker 1 anuncia un puerto al que nadie escucha, así que el cliente no puede llegar al líder de esas particiones.

**Arreglo:** `advertisedPort: 29092` para el broker 1 (hay rolling update).

**En la entrevista:** es el problema de red más típico de Kafka en Kubernetes: "el bootstrap funciona pero luego no". Herramienta clave: `kcat -L -b <bootstrap>` o `kafka-broker-api-versions.sh` muestran las direcciones anunciadas. Siempre hay que comprobar que la dirección anunciada sea alcanzable **desde donde está el cliente**.

---

## 05. Topics que no aparecen

**Diagnóstico**
1. `kubectl get kafkatopic` → `invoices` sin `READY` ni status; `invoices-audit` con `READY False`.
2. `kubectl get kafkatopic invoices --show-labels` → `strimzi.io/cluster=kafka-labs` (con *s*). El Topic Operator solo observa recursos con la label de **su** cluster: lo ignora sin dar error.
3. `kubectl get kafkatopic invoices-audit -o jsonpath='{.status.conditions}'` → error tipo *InvalidReplicationFactorException: Replication factor: 4 larger than available brokers: 3*.

**Causa raíz:** dos errores distintos, uno silencioso y otro con mensaje. La label equivocada es la trampa clásica: no hay `status` porque ningún operador procesa ese recurso.

**Arreglo:** corregir la label (`kubectl label kafkatopic invoices strimzi.io/cluster=kafka-lab --overwrite`) y bajar `replicas` a 3 en `invoices-audit`.

**En la entrevista:** "un recurso sin `status` significa que ningún controlador lo ha visto". Las causas típicas son una label o un namespace equivocados, o el operador caído (ver 07). Prevención: políticas de admisión (Kyverno/OPA) que exijan la label correcta.

---

## 06. Reconciliación pausada

**Diagnóstico**
1. `kubectl get kafka kafka-lab -o yaml` → el `spec` tiene el cambio de `log.retention.ms`, pero no se aplica.
2. `kubectl describe kafka kafka-lab` → condición `ReconciliationPaused`.
3. `kubectl get kafka kafka-lab -o jsonpath='{.metadata.annotations}'` → `strimzi.io/pause-reconciliation: "true"`.

**Causa raíz:** alguien pausó la reconciliación (habitual durante una intervención manual) y no la quitó. El operador ignora cualquier cambio del `Kafka` mientras esté pausado.

**Arreglo:** `kubectl annotate kafka kafka-lab strimzi.io/pause-reconciliation-`. Al reanudarse, el operador aplica `log.retention.ms` **sin reiniciar** brokers, porque es una config dinámica a nivel de cluster.

**En la entrevista:** la pausa es útil para hacer cambios manuales sin que el operador los revierta, pero es un estado peligroso de olvidar. Conviene una alerta sobre la condición `ReconciliationPaused` (el operador expone métricas de recursos pausados). La misma anotación existe en `KafkaTopic`, `KafkaConnect`, etc.

---

## 07. Operador caído

**Diagnóstico**
1. `kubectl get kafkatopic audit-log` → sin status (igual que el caso de la label en 05, pero aquí la label es correcta).
2. `kubectl get deploy` → `kafka-lab-entity-operator 0/0` y `strimzi-cluster-operator 0/0`.
3. Producir en `orders` funciona: el plano de datos está bien.

**Causa raíz:** el Cluster Operator está a 0 réplicas. Sin él, nadie restaura el Entity Operator (también a 0). Sin Entity Operator, nadie procesa los `KafkaTopic`.

**Arreglo:** `kubectl scale deploy strimzi-cluster-operator --replicas=1`. El operador reconcilia el `Kafka`, vuelve a poner el Entity Operator a 1 réplica y el topic se crea.

**En la entrevista:**
- **El operador no está en el camino de los datos.** Su caída no afecta a producers ni consumers; afecta a cambios, autocuración de config, rotación de certificados (los certificados que Strimzi genera caducan: un operador caído durante meses acaba en incidente) y gestión de topics y usuarios.
- Arreglar el síntoma (escalar el Entity Operator a mano) no sirve: la causa es el Cluster Operator.
- Alertas útiles: el deployment del operador no disponible y `strimzi_reconciliations_failed_total`.

---

## 08. Rolling update bloqueado por particiones sub-replicadas

**Diagnóstico**
1. `kubectl get pods -o wide` → `kafka-lab-dual-role-2` en `Running` pero sin responder, o `Terminating`/`Unknown`. `kubectl get nodes` → su worker está `NotReady`.
2. `kafka-cli.sh kafka-topics.sh --describe --under-replicated-partitions` → todas las particiones tienen ISR `{0,1}`.
3. `kubectl logs deploy/strimzi-cluster-operator | grep -iE 'roll|availability|under'` → el operador no puede reiniciar los brokers 0 ni 1 porque dejaría particiones por debajo de `min.insync.replicas`. Tampoco puede reiniciar el 2 (su nodo no responde).
4. Tras `operationTimeoutMs` (5 min por defecto), la reconciliación falla y se reintenta.

**Causa raíz:** el cambio (`queued.max.requests`, no dinámico) exige reiniciar los brokers. Pero un nodo está caído: el broker 2 no está en el ISR, y reiniciar 0 o 1 dejaría ISR = 1 < min ISR = 2. **El roller se niega a provocar una indisponibilidad.** Es una protección, no un fallo.

**Arreglo:** primero se resuelve la sub-replicación (recuperar el nodo: aquí, `docker unpause <worker>`). Cuando el ISR vuelve a 3, el roller continúa solo.

**En la entrevista:** "nunca encadenes un cambio con un incidente abierto". El orden correcto es: sano → cambio → verificar. Si el cambio es urgente y el nodo no vuelve, opciones: reemplazar el broker (borrar PVC + pod para que se reconstruya en otro nodo) o asumir el riesgo bajando temporalmente `min.insync.replicas` de forma consciente, documentada y reversible.

---

## 09. NetworkPolicy bloquea a la UI

**Diagnóstico**
1. Los logs de Kafka UI (`kubectl logs deploy/kafka-ui`) muestran timeouts de conexión a `kafka-lab-kafka-bootstrap:9092`.
2. Desde un broker funciona; desde el host también (es otro listener).
3. `kubectl get networkpolicy` → `kafka-lab-network-policy-kafka`. `kubectl get networkpolicy kafka-lab-network-policy-kafka -o yaml` → el puerto 9092 solo acepta pods con `app=kafka-clients`.
4. `kubectl get kafka kafka-lab -o yaml` → `networkPolicyPeers` en el listener `plain`.

**Causa raíz:** Strimzi genera NetworkPolicies a partir de `networkPolicyPeers` en cada listener. Al restringir el listener `plain`, los pods sin esa label (la UI) ya no pueden conectar.

**Arreglo:** o quitar `networkPolicyPeers`, o (mejor) añadir la label `app: kafka-clients` a los pods de la UI y de cualquier cliente legítimo.

**En la entrevista:** el operador y el Entity Operator usan el listener interno de replicación (9091, TLS), que Strimzi siempre permite, por eso siguen funcionando. Si la UI sigue funcionando tras romper el escenario, es que tu CNI no aplica NetworkPolicies. Comprueba siempre que tu CNI las soporta: Calico o Cilium sí, flannel no.

---

## 10. Hot partition

**Diagnóstico**
1. `kafka-cli.sh kafka-consumer-groups.sh --describe --group invoice-workers` → 6 particiones repartidas entre 3 consumers, pero solo **una** partición tiene `LOG-END-OFFSET` grande y lag. Las demás están a 0 o casi.
2. `kafka-cli.sh kafka-get-offsets.sh --topic orders` → una partición con ~200 000 mensajes más que las demás.
3. Consumir unos pocos mensajes con `--property print.key=true` → todos con la clave `tenant-42`.

**Causa raíz:** el productor usa la misma clave para todo el lote. El particionador envía cada clave siempre a la misma partición, y **una partición solo la consume un miembro del grupo**. Escalar consumers no ayuda: los otros dos no tienen trabajo.

**Arreglo:** es de diseño, no de infraestructura.
- Clave más granular (`tenant-42:invoice-<id>`) si el orden solo importa por factura.
- Si el orden por tenant es obligatorio: dentro del consumer, paralelizar por subclave manteniendo el orden por factura (por ejemplo con Confluent Parallel Consumer).

**En la entrevista:** "más consumers no arreglan una hot partition", y "más particiones tampoco, si la clave es la misma". Detección: métrica de bytes/mensajes de entrada por partición, y lag por partición, no solo por grupo.

---

## 11. Pérdida de quórum (2 de 3 nodos caídos)

**Diagnóstico**
1. `kubectl get nodes` → dos workers `NotReady`.
2. `kafka-cli.sh kafka-metadata-quorum.sh describe --status` → falla, o muestra al líder sin mayoría y con `LastFetchTimestamp` viejos en los otros votantes.
3. `kafka-cli.sh kafka-topics.sh --describe --topic orders` (si responde) → ISR = 1 en todas las particiones.
4. El producer con `acks=all` falla con `NOT_ENOUGH_REPLICAS` o timeout.

**Causa raíz:** con nodos combinados, cada nodo es broker **y** controller. Al perder 2 de 3:
- **Quórum KRaft:** 1 de 3 votantes no es mayoría. No se pueden elegir líderes nuevos, crear topics ni cambiar metadatos.
- **Datos:** ISR = 1 < min ISR = 2. `acks=all` se rechaza; `acks=1` podría escribir en particiones cuyo líder siga vivo, a riesgo de perder datos.

**Arreglo:** recuperar al menos un nodo (`docker unpause <worker>`). Con 2 de 3, el quórum y min ISR vuelven a cumplirse.

**En la entrevista:**
- Hay que distinguir **disponibilidad de datos** (ISR/min ISR) de **disponibilidad de metadatos** (quórum).
- Para tolerar un fallo de zona + otro simultáneo, se usan 5 controllers o controllers en pool separado y repartidos.
- `unclean.leader.election.enable=true` devolvería la disponibilidad a costa de perder datos: se habla de ella, no se activa sin una decisión de negocio.

---

## 12. Retención agresiva

**Diagnóstico**
1. Producir, esperar unos minutos y consumir desde `earliest` con un grupo nuevo: no hay nada.
2. `kafka-cli.sh kafka-get-offsets.sh --topic orders --time -2` (offset más antiguo) vs `--time -1` (el último): son iguales o casi; los datos se han borrado.
3. `kafka-cli.sh kafka-configs.sh --describe --entity-type topics --entity-name orders` → `retention.ms=15000`, `segment.ms=10000`.
4. `kubectl get kafkatopic orders -o yaml` → el cambio está en el `KafkaTopic` (por eso el operador no lo revierte: es el estado deseado).

**Causa raíz:** la retención es de 15 s y los segmentos se cierran cada 10 s, así que cada pocos minutos (`log.retention.check.interval.ms`, 5 min por defecto) se borra todo lo que tiene más de 15 s.

**Arreglo:** restaurar `retention.ms: 604800000` y quitar `segment.ms` en el `KafkaTopic`. Los datos borrados no se recuperan.

**En la entrevista:**
- La retención se aplica por **segmentos cerrados**: el segmento activo nunca se borra, así que la retención real es "al menos `retention.ms`", y puede ser mucho más con segmentos grandes.
- Un consumer cuyo offset ha sido borrado recibe `OffsetOutOfRange` y salta según `auto.offset.reset`, lo que supone pérdida silenciosa si es `latest`.
- La retención debe ser mayor que el lag máximo tolerable más el tiempo de recuperación de un incidente.
