# Runbook: plan de comandos para descartar causas

El objetivo es **descartar capas en orden**, no adivinar. Cada paso dice qué comando ejecutar, cómo es un resultado sano, qué queda descartado si lo es y dónde mirar si no.

Para el lab:
```bash
alias k='kubectl --context kind-kafka-lab -n kafka'
alias kcli='./strimzi/scripts/kafka-cli.sh'
```
En un cluster real, sustituye `kcli` por un `kubectl exec` en un broker, o por un pod de cliente con las herramientas de Kafka.

Barrido automático de los pasos 0-7: `./strimzi/troubleshooting/triage.sh`. En la entrevista hazlo a mano y explicando: el script es para practicar y para comprobar que no te has saltado nada.

---

## Parte A. Triaje en 5 minutos (siempre igual)

### Paso 0. Contexto: ¿estoy mirando el cluster correcto?
```bash
kubectl config current-context
k get kafka
```
| Sano | Si no |
|------|-------|
| El contexto y el namespace son los esperados y existe el `Kafka` | Para. Un diagnóstico sobre el cluster equivocado es peor que ninguno. |

### Paso 1. ¿Funciona el plano de datos? (la pregunta del impacto)
```bash
# Producir 1 mensaje con acks=all y consumirlo
echo "triage:$(date +%s)" | kcli kafka-console-producer.sh --topic orders \
  --property parse.key=true --property key.separator=: --producer-property acks=all
kcli kafka-console-consumer.sh --topic orders --max-messages 1 --timeout-ms 10000 --from-beginning
```
| Sano | Descarta | Si falla |
|------|----------|----------|
| Produce sin error y consume | Caída total del cluster. El problema es parcial (algunas particiones, algunos clientes, una ruta de red) o de **plano de control** (operador, cambios que no se aplican). | Hay impacto en clientes: prioriza **mitigar**. Ve a los pasos 4 y 5 (quórum e ISR). |

> Dilo en voz alta: *"Primero quiero saber si hay impacto en clientes. Eso decide si mitigo antes de investigar."*

### Paso 2. ¿Qué dice el operador? (estado deseado vs real)
```bash
k get kafka,kafkanodepool,kafkatopic
k get kafka kafka-lab -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
k get kafka kafka-lab -o jsonpath='{.metadata.annotations}{"\n"}'
```
| Sano | Descarta | Si no |
|------|----------|-------|
| `Ready=True`, sin warnings, sin anotación `pause-reconciliation` | Spec inválida, versión no soportada, reconciliación pausada o fallida. | El `message` suele decir la causa exacta: versión no soportada (01), `ReconciliationPaused` (06), timeout de rolling (03, 08). Un `KafkaTopic` sin status → label/namespace mal o Entity Operator caído (05, 07). |

### Paso 3. ¿Están vivos los operadores?
```bash
k get deploy
k logs deploy/strimzi-cluster-operator --tail=50 | grep -E 'ERROR|WARN' | tail -20
k logs deploy/kafka-lab-entity-operator -c topic-operator --tail=30 | grep -E 'ERROR|WARN'
```
| Sano | Descarta | Si no |
|------|----------|-------|
| `strimzi-cluster-operator 1/1`, `kafka-lab-entity-operator 1/1`, sin errores recientes | Fallo del plano de control. | Operador a 0 o en crash → nada se reconcilia (07). Errores de roll → ver paso 6. |

### Paso 4. Kubernetes: nodos y pods
```bash
kubectl get nodes
k get pods -o wide
k get events --sort-by=.lastTimestamp | tail -20
```
| Sano | Descarta | Si no |
|------|----------|-------|
| Nodos `Ready` y sin `SchedulingDisabled`. Pods `Running` y `READY 1/1`, con reinicios estables. Sin eventos `Warning` recientes. | Problemas de scheduling, recursos o nodos. | `Pending` → `describe pod` (cordon, anti-affinity, PV local: 02). `CrashLoopBackOff` → `describe pod` + `logs --previous` (OOMKilled: 03). Nodo `NotReady` → caída de nodo (08, 11). |

```bash
# Si algún pod no está sano:
k describe pod <pod> | sed -n '/State:/,/Ready:/p;/Events:/,$p'
k logs <pod> --previous --tail=50
```

### Paso 5. Kafka: quórum de controllers
```bash
kcli kafka-metadata-quorum.sh describe --status
kcli kafka-metadata-quorum.sh describe --replication
```
| Sano | Descarta | Si no |
|------|----------|-------|
| Hay `LeaderId`, `HighWatermark` avanza, todos los votantes con `Lag` ~0 y `LastFetchTimestamp` reciente | Pérdida de quórum o un controller rezagado. | Sin respuesta o con votantes con lag/fetch antiguo → controllers caídos. Con mayoría perdida no hay cambios de metadatos (11). |

### Paso 6. Kafka: réplicas y líderes
```bash
kcli kafka-topics.sh --describe --unavailable-partitions
kcli kafka-topics.sh --describe --under-replicated-partitions
kcli kafka-topics.sh --describe --under-min-isr-partitions
kcli kafka-topics.sh --describe --topic orders
```
| Sano | Descarta | Si no |
|------|----------|-------|
| Las tres primeras salen **vacías**; los líderes están repartidos entre brokers | Pérdida de datos inminente, broker fuera del ISR, rolling bloqueado por ISR. | `unavailable` → particiones sin líder (impacto total en ellas). `under-min-isr` → `acks=all` falla en ellas. `under-replicated` → un broker está fuera; mira cuál y vuelve al paso 4. Rolling atascado + URP = 08. |

### Paso 7. Kafka: consumers
```bash
kcli kafka-consumer-groups.sh --list
kcli kafka-consumer-groups.sh --describe --group <grupo>
kcli kafka-consumer-groups.sh --describe --group <grupo> --members --verbose
```
| Sano | Descarta | Si no |
|------|----------|-------|
| El lag es bajo y estable, todas las particiones tienen `CONSUMER-ID` y está repartido entre miembros | Problemas de consumo. | El lag concentrado en una partición = hot partition (10). Lag en todas las particiones y creciendo = consumer lento o caído. Sin miembros = la app no está corriendo. `CURRENT-OFFSET` por debajo del offset más antiguo = la retención borró datos (12). |

### Paso 8. Red y clientes (si el cliente concreto falla y lo demás no)
```bash
k get svc
k get kafka kafka-lab -o jsonpath='{range .status.listeners[*]}{.name}: {.bootstrapServers}{"\n"}{end}'
k get networkpolicy
k get kafka kafka-lab -o jsonpath='{range .spec.kafka.listeners[*]}{.name} peers={.networkPolicyPeers}{"\n"}{end}'
# Desde un pod en el mismo namespace que el cliente:
kubectl run nettest --rm -it --image=busybox --restart=Never -- nc -zv -w3 kafka-lab-kafka-bootstrap.kafka 9092
```
| Sano | Descarta | Si no |
|------|----------|-------|
| El bootstrap y cada broker son alcanzables desde donde está el cliente, y la dirección anunciada coincide con una ruta real | Problemas de red, de listener o de anuncio. | El bootstrap funciona pero luego hay timeouts en ciertas particiones = `advertised` mal (04). Conexión rechazada desde ciertos pods = NetworkPolicy (09). |

### Paso 9. ¿Qué cambió?
```bash
k get kafka kafka-lab -o yaml | diff <(command kubectl --context kind-kafka-lab -n kafka create --dry-run=client -o yaml -f strimzi/manifests/kafka.yaml) - | head -40
k get kafkanodepool dual-role -o yaml | grep -A20 '^spec:'
k get kafkatopic orders -o yaml | grep -A10 '^spec:'
```
En producción: `git log` del repo GitOps, `kubectl get events`, auditoría del API server, historial de Argo/Flux.

---

## Parte B. Árbol por síntoma

**"No se puede producir"**
1. ¿Falla todo o solo algunas particiones? → `producer.py` muestra la partición de cada fallo.
   - Todo → paso 5 (quórum) y paso 6 (`--under-min-isr-partitions`).
   - Algunas → `--describe --topic` y busca el líder común de las que fallan. Luego, paso 4 (¿está vivo ese broker?) y paso 8 (¿se anuncia bien?).
2. ¿Qué error da?
   - `NOT_ENOUGH_REPLICAS` → ISR < min ISR (paso 6).
   - `NOT_LEADER_OR_FOLLOWER` transitorio → hay una elección de líder en curso; es normal durante un rolling.
   - Timeout sin error → red o anuncio (paso 8), o un broker congelado (paso 4).
   - `TOPIC_AUTHORIZATION_FAILED` → ACLs y `KafkaUser`.
   - `RecordTooLarge` → `max.message.bytes`.

**"No se consume / hay lag"**
1. Paso 7. ¿Hay miembros en el grupo?
   - No → la aplicación no corre o no conecta: mira el deployment de la app y luego el paso 8.
   - Sí → mira cómo se reparte el lag:
     - Una sola partición → hot key (10).
     - Todas, y crece → consumer lento. Comprueba si hay rebalanceos en bucle en los logs de la app (`max.poll.interval.ms`).
     - Una partición atascada en el mismo offset → poison pill (E8).
2. ¿Faltan mensajes antiguos? → retención (12).

**"El cambio no se aplica"**
1. Paso 2: ¿`ReconciliationPaused`? ¿error de validación?
2. Paso 3: ¿operador vivo?
3. ¿El recurso tiene la label `strimzi.io/cluster` correcta y está en el namespace correcto?
4. ¿El cambio exige rolling y el roller está bloqueado? → paso 6 (URP) y logs del operador.
5. ¿El cambio está en el `KafkaTopic` o se hizo con la CLI? Si fue con la CLI, el operador lo revierte (S5).

**"Un pod de Kafka no está Running"**
1. `Pending` → `describe pod` → Events: cordon, taints, anti-affinity, PV local (02), o falta de CPU/RAM.
2. `CrashLoopBackOff` → `describe pod` → si `OOMKilled`, ver 03; si no, `logs --previous` (config inválida, disco lleno, `Cluster ID` distinto en el volumen).
3. `Running` pero `0/1` → readiness: el broker arranca pero no se une (quórum, paso 5) o está recuperando logs (lleva tiempo con mucho dato).

**"Va lento"**
1. Paso 6: ¿hay URP? Las réplicas que se ponen al día consumen red y disco.
2. ¿Hay un rolling update en curso? (paso 2 y `k get pods -w`)
3. ¿Los líderes están desbalanceados? (`--describe`: ¿un broker es líder de casi todo?) → `kafka-leader-election.sh --election-type preferred --all-topic-partitions`.
4. Recursos del pod: `kubectl top pods` (requiere metrics-server), throttling de CPU y espacio en disco: `k exec <pod> -c kafka -- df -h /var/lib/kafka`.

---

## Parte C. Frases útiles mientras ejecutas

- *"Antes de tocar nada, voy a confirmar el impacto: produzco y consumo un mensaje."*
- *"El recurso no tiene status, así que ningún operador lo está procesando. Descarto primero que el operador esté caído y luego la label."*
- *"Kafka y el operador son planos distintos. Kafka funciona; el problema es que los cambios no se reconcilian."*
- *"Los fallos son solo en particiones con líder en el broker 1, así que no es el cluster entero: es algo de ese broker o de cómo se llega a él."*
- *"Mi hipótesis es X. Si es cierta, en este comando debería ver Y."*
- *"Esto lo mitigo ahora con Z. La causa raíz y la prevención las dejo para el postmortem."*
