# 4. Kafka en Kubernetes con Strimzi

Esta parte repite el laboratorio sobre Kubernetes (kind) con el operador **Strimzi**. Los conceptos de Kafka no cambian. Lo que cambia es **quién opera el cluster**: aquí lo hace un operador a partir de recursos declarativos, no tú con `docker` y scripts.

Puesta en marcha: ver [strimzi/README.md](../strimzi/README.md).

---

## 4.1 Conceptos

### Operador (patrón Operator)
Un controlador que vive dentro de Kubernetes, observa unos recursos personalizados (CRDs) y ejecuta en bucle *reconciliación*: compara el estado deseado (el YAML) con el real (pods, configs, topics) y actúa para igualarlos. Codifica el conocimiento operativo de un humano: cómo arrancar, reiniciar, escalar o actualizar Kafka sin perder datos.

### Componentes de Strimzi
| Componente | Qué hace |
|-----------|----------|
| **Cluster Operator** | Gestiona `Kafka`, `KafkaNodePool`, `KafkaConnect`, `KafkaMirrorMaker2`, `KafkaBridge`, `KafkaRebalance`. Crea pods, services, configmaps, certificados y hace rolling updates. |
| **Entity Operator** | Desplegado por el Cluster Operator para cada cluster. Contiene el Topic Operator y el User Operator. |
| **Topic Operator** | Sincroniza recursos `KafkaTopic` con los topics reales. |
| **User Operator** | Sincroniza `KafkaUser` con usuarios SCRAM/TLS, ACLs y cuotas. |
| **Kafka Exporter** | Expone métricas Prometheus de lag por consumer group y offsets por partición. |

### CRDs principales
- **`Kafka`**: el cluster: versión, listeners, config de brokers, rack awareness, entity operator, exporter.
- **`KafkaNodePool`**: un grupo de nodos con roles (`controller`, `broker` o ambos), réplicas, almacenamiento, recursos y plantilla de pod. Un cluster puede tener varios pools (por ejemplo controllers dedicados + brokers, o brokers con discos distintos).
- **`KafkaTopic`**: un topic (particiones, réplicas, config).
- **`KafkaUser`**: un usuario con autenticación, ACLs y cuotas.
- **`KafkaRebalance`**: una petición a Cruise Control para redistribuir particiones (no se usa en este lab).

Desde Strimzi 1.0 solo existe la API `kafka.strimzi.io/v1`, y solo KRaft (no hay ZooKeeper).

### StrimziPodSet en lugar de StatefulSet
Strimzi no usa StatefulSets. Usa su propio recurso `StrimziPodSet`, que le permite tener pods con configuración distinta en el mismo grupo, borrar un nodo concreto al escalar (no solo el último) y controlar el orden de reinicio.

### Rolling update controlado (KafkaRoller)
Cuando un cambio exige reiniciar brokers (versión, config no dinámica, recursos, certificados), el operador:
1. Reinicia **un broker cada vez**.
2. Antes de reiniciar uno, comprueba que hacerlo **no deja ninguna partición por debajo de `min.insync.replicas`**. Si lo haría, espera.
3. Deja el controller activo del quórum KRaft para el final.
4. Espera a que el broker vuelva y se ponga al día antes de pasar al siguiente.

Los cambios de config **dinámicos** (por ejemplo `log.retention.ms` a nivel de broker) se aplican sin reiniciar.

### Listeners en Kubernetes
| Tipo | Uso |
|------|-----|
| `internal` | Solo desde dentro del cluster (`<cluster>-kafka-bootstrap.<ns>.svc:9092`). |
| `nodeport` | Un NodePort por broker + uno de bootstrap. Es el que usa este lab con kind. |
| `loadbalancer` | Un LoadBalancer por broker + bootstrap (cloud). |
| `ingress` / `route` | Vía Ingress NGINX con TLS passthrough / Routes de OpenShift. |
| `cluster-ip` | Services ClusterIP por broker, para exponer con tu propia solución. |

Kafka necesita que **cada broker sea direccionable individualmente**, porque el cliente habla directamente con el líder de cada partición. Por eso hay un service por broker y no basta con un único balanceador. El `advertisedHost`/`advertisedPort` es lo que el broker devuelve al cliente en los metadatos: si está mal, el bootstrap funciona y luego todo falla.

### Rack awareness en Kubernetes
`spec.kafka.rack.topologyKey: topology.kubernetes.io/zone` hace que cada broker reciba `broker.rack` = zona de su nodo, y Kafka coloca las réplicas de cada partición en zonas distintas. En este lab cada worker de kind tiene una zona (`zone-a`, `zone-b`, `zone-c`). Se combina con anti-affinity para que dos brokers no compartan nodo.

### Almacenamiento
Cada nodo tiene un PVC. En kind se usa el provisioner `local-path`: el volumen vive en el disco de un worker concreto, así que **el pod queda atado a ese nodo**. Es lo que pasa en producción con discos locales, y explica por qué un broker no "se mueve" a otro nodo si el suyo cae.

### Topic Operator unidireccional
El `KafkaTopic` es la fuente de verdad:
- Cambios en el recurso → se aplican al topic.
- Cambios hechos por fuera (CLI, UI) a un topic gestionado → se **revierten** en la siguiente reconciliación.
- Topics creados por fuera **no** generan un `KafkaTopic`: quedan sin gestionar.
- Reducir particiones o cambiar `replicas` directamente no se aplica: el recurso queda `Ready=False` con un error en `status`.
- Borrar el `KafkaTopic` borra el topic (y sus datos).

---

## 4.2 Equivalencias Docker → Strimzi

| Laboratorio Docker | Laboratorio Strimzi |
|--------------------|---------------------|
| `docker compose up -d` | `./strimzi/scripts/up.sh` |
| `docker compose down` | `./strimzi/scripts/down.sh` |
| `./scripts/create-topics.sh` | `kubectl apply -f strimzi/manifests/topics.yaml` |
| `docker exec kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 ...` | `./strimzi/scripts/kafka-cli.sh kafka-topics.sh ...` |
| Contenedor `kafka1` / `kafka2` / `kafka3` | Pod `kafka-lab-dual-role-0` / `-1` / `-2` |
| `docker stop kafka1` (broker caído y se queda caído) | `docker pause kafka-lab-worker` (nodo k8s caído). `kubectl delete pod` no sirve: el operador lo recrea. |
| `docker pause kafka2` | `docker pause <worker donde vive el pod>` |
| `docker logs kafka1` | `kubectl -n kafka logs kafka-lab-dual-role-0` |
| Editar `docker-compose.yml` y recrear | Editar `kafka.yaml` + `kubectl apply` → rolling update del operador |
| Kafka UI en `localhost:8080` | Igual (`kafka-ui.yaml`, NodePort 30080) |

Los scripts Python funcionan sin cambios: los brokers se anuncian en `localhost:19092/29092/39092`, igual que en Docker.

Para saber en qué worker vive cada broker (lo necesitas en los experimentos):

```bash
kubectl -n kafka get pods -l strimzi.io/broker-role=true -o wide
# NAME                    ...  NODE
# kafka-lab-dual-role-0   ...  kafka-lab-worker2
```

Comandos útiles:

```bash
kubectl -n kafka get kafka,kafkanodepool,kafkatopic        # estado de los recursos
kubectl -n kafka describe kafka kafka-lab                  # conditions y eventos
kubectl -n kafka get strimzipodset                         # el "StatefulSet" de Strimzi
kubectl -n kafka logs deploy/strimzi-cluster-operator -f   # qué está haciendo el operador
kubectl -n kafka get events --sort-by=.lastTimestamp
```

Todos los experimentos de [2-fallos-y-experimentos.md](2-fallos-y-experimentos.md) se pueden hacer aquí con la tabla de arriba. Los de abajo son específicos de Kubernetes y del operador.

---

## 4.3 Experimentos con Strimzi

### S1. Borrar un pod: autocuración

**Objetivo:** ver la diferencia entre "proceso caído" y "nodo caído" en Kubernetes.

**Pasos:**
1. Terminal A: `python scripts/producer.py --topic orders --count 2000`
2. Terminal B: `kubectl -n kafka delete pod kafka-lab-dual-role-0`
3. `kubectl -n kafka get pods -w`
4. `./strimzi/scripts/kafka-cli.sh kafka-topics.sh --describe --topic orders`

**Resultado esperado:** el `StrimziPodSet` recrea el pod en segundos, en el **mismo nodo** (el PVC local lo ata allí) y con los mismos datos. Las particiones lideradas por el broker 0 cambian de líder y luego vuelve al ISR. El producer reintenta y no pierde mensajes.

**Lección:** en Kubernetes "tirar un broker" con `kubectl delete pod` no lo deja caído: es un reinicio. Para simular una caída real hay que tirar el nodo (S2).

---

### S2. Caída de un nodo de Kubernetes

**Objetivo:** reproducir E1 (caída de broker) en su versión de infraestructura.

**Pasos:**
1. Mira en qué worker vive `kafka-lab-dual-role-0` (`kubectl get pods -o wide`), por ejemplo `kafka-lab-worker2`.
2. Terminal A: `python scripts/producer.py --topic orders --count 2000`
3. Terminal B: `docker pause kafka-lab-worker2`
4. Tras ~30 s: describe `orders`. Tras ~1 min: `kubectl get nodes` (el nodo pasa a `NotReady`).
5. `docker unpause kafka-lab-worker2` y observa cómo el broker vuelve al ISR.

**Resultado esperado:** Kafka detecta la caída antes que Kubernetes: el controller KRaft quita al broker del ISR y elige nuevos líderes en segundos. Kubernetes marca el nodo `NotReady` después, y **no** reprograma el pod en otro nodo (el volumen es local y la anti-affinity no lo permitiría). El cluster sigue con 2 brokers y `min.insync.replicas=2`, así que `acks=all` sigue funcionando.

**Lección:** la alta disponibilidad la da la replicación de Kafka, no Kubernetes. Kubernetes reinicia procesos; no sustituye RF=3.

---

### S3. Dos nodos caídos: min ISR y quórum KRaft

**Objetivo:** reproducir E2 y ver el efecto sobre el quórum.

**Pasos:**
1. `docker pause kafka-lab-worker2 kafka-lab-worker3`
2. `python scripts/producer.py --topic orders --count 5 --acks all`
3. `kubectl -n kafka get kafka kafka-lab -o jsonpath='{.status.conditions}'`
4. `docker unpause kafka-lab-worker2 kafka-lab-worker3`

**Resultado esperado:** con un solo broker vivo, `acks=all` falla por `NOT_ENOUGH_REPLICAS` (o por timeout). Además, con 1 de 3 controllers, el quórum KRaft pierde la mayoría: no puede elegir líderes nuevos ni aplicar cambios de metadatos. El operador también se queda bloqueado esperando.

**Lección:** con nodos combinados, perder 2 de 3 tumba datos **y** control. Por eso en producción los controllers suelen ir en un pool separado.

---

### S4. Gestión declarativa de topics

**Objetivo:** entender el Topic Operator.

**Pasos:**
1. Edita `strimzi/manifests/topics.yaml`: `orders` pasa a `partitions: 8`. `kubectl apply -f strimzi/manifests/topics.yaml`.
2. Describe el topic con la CLI: ahora tiene 8 particiones.
3. Ahora pon `partitions: 4` y aplica otra vez.
4. `kubectl -n kafka get kafkatopic orders -o yaml` y mira `status.conditions`.
5. Deja `partitions: 8` en el YAML (no se puede volver atrás).

**Resultado esperado:** subir particiones se aplica. Bajarlas no: el recurso queda `Ready=False` con un error que explica que Kafka no permite reducir particiones; el topic real sigue con 8.

**Lección:** el operador no puede saltarse los límites de Kafka. Y recuerda E10: subir particiones rompe el orden por clave.

---

### S5. Drift: cambios por fuera del operador

**Objetivo:** ver que el `KafkaTopic` manda.

**Pasos:**
1. Cambia la retención de `orders` con la CLI:
   ```bash
   ./strimzi/scripts/kafka-cli.sh kafka-configs.sh --alter --entity-type topics \
     --entity-name orders --add-config retention.ms=60000
   ```
2. Consulta la config enseguida (`--describe`) y otra vez a los 2 minutos.
3. Crea un topic por CLI: `./strimzi/scripts/kafka-cli.sh kafka-topics.sh --create --topic manual-topic --partitions 1 --replication-factor 3`
4. `kubectl -n kafka get kafkatopic`

**Resultado esperado:** la retención vuelve a 7 días en la siguiente reconciliación periódica (o enseguida si tocas el `KafkaTopic`). `manual-topic` existe en Kafka pero no aparece como `KafkaTopic`: nadie lo gestiona.

**Lección:** en un entorno con operador, los cambios manuales son temporales o quedan fuera de control. Toda config va en Git (GitOps).

---

### S6. Rolling update con tráfico

**Objetivo:** ver el KafkaRoller y comprobar que un reinicio completo no pierde mensajes.

**Pasos:**
1. Terminal A: `python scripts/consumer.py --topic orders --group roll-test`
2. Terminal B: `python scripts/producer.py --topic orders --count 5000`
3. Terminal C: dispara un rolling restart manual:
   ```bash
   kubectl -n kafka annotate strimzipodset kafka-lab-dual-role strimzi.io/manual-rolling-update=true
   kubectl -n kafka get pods -w
   ```
4. Repite cambiando una config **no dinámica** en `kafka.yaml` (por ejemplo añade `queued.max.requests: 600` en `spec.kafka.config`) y `kubectl apply`.
5. Repite con una config **dinámica a nivel de cluster** (`log.retention.ms: 259200000`, retención por defecto de 3 días para topics sin override).

**Resultado esperado:** en 3 y 4 los pods se reinician **de uno en uno**, cada uno espera al anterior, y el último suele ser el controller activo. El producer ve errores transitorios que reintenta; el consumer sufre rebalanceos cortos pero no pierde mensajes. En 5 no se reinicia nada: el operador aplica la config en caliente.

**Lección:** es lo que harías a mano en un upgrade (comprobar ISR, reiniciar uno, esperar, siguiente) automatizado. Pregunta típica: *"¿cómo actualizas Kafka sin downtime?"*

---

### S7. Rack awareness

**Objetivo:** comprobar que las réplicas se reparten por zonas.

**Pasos:**
1. Mira el `broker.rack` de cada broker:
   ```bash
   for i in 0 1 2; do
     ./strimzi/scripts/kafka-cli.sh kafka-configs.sh --describe \
       --entity-type brokers --entity-name $i --all | grep broker.rack
   done
   ```
2. Describe `orders` y comprueba que cada partición tiene una réplica por broker (es decir, por zona).

**Resultado esperado:** cada broker tiene una zona distinta y ninguna partición tiene dos réplicas en la misma zona.

**Lección:** con RF=3 y 3 zonas, perder una zona entera (S2) deja 2 réplicas de cada partición, justo `min.insync.replicas`. Con rack awareness desactivado, Kafka podría poner dos réplicas en la misma zona.

---

### S8. Lag con Kafka Exporter

**Objetivo:** ver las métricas que usarías para alertar.

**Pasos:**
1. Arranca un consumer lento: `python scripts/consumer.py --topic orders --group lag-demo --sleep 1`
2. Produce 500 mensajes.
3. Consulta las métricas:
   ```bash
   kubectl -n kafka port-forward deploy/kafka-lab-kafka-exporter 9404:9404 &
   curl -s localhost:9404/metrics | grep 'kafka_consumergroup_lag{.*lag-demo'
   ```

**Resultado esperado:** `kafka_consumergroup_lag` por partición crece mientras produces y baja despacio mientras el consumer procesa.

**Lección:** el lag es la métrica principal de salud de un consumer. En producción se exporta a Prometheus y se alerta sobre lag sostenido o creciente, no sobre un valor puntual.

---

## 4.4 Preguntas de entrevista sobre Kafka en Kubernetes

**¿Por qué usar un operador y no un Helm chart con un StatefulSet?**
Un chart despliega una vez; un operador opera continuamente. Strimzi sabe reiniciar brokers respetando min ISR, renovar certificados, gestionar topics y usuarios como código, escalar y actualizar versiones. Con un StatefulSet todo eso es manual.

**¿Qué pasa si se cae el operador?**
Kafka sigue funcionando: el operador no está en el camino de datos. Solo se pierde la reconciliación (cambios, autocuración de config, rolling updates, renovación de certificados) hasta que vuelva.

**¿Cómo expones Kafka fuera de Kubernetes y por qué es difícil?**
El cliente necesita llegar a cada broker individualmente, así que necesitas una dirección por broker (NodePort, LoadBalancer o Ingress con TLS passthrough y SNI) y que `advertised.listeners` coincida con esa dirección. Un único balanceador delante no basta.

**¿Discos locales o red (EBS, PD)?**
Locales: más rendimiento y baratos, pero el pod queda atado al nodo; si el nodo muere, el broker se reconstruye replicando desde los demás. Red: el pod puede moverse con su volumen a otro nodo de la misma zona, a cambio de latencia y coste. En ambos casos la durabilidad la sigue dando RF=3.

**¿Cómo escalas brokers en Strimzi?**
Subes `replicas` en el `KafkaNodePool`. Los brokers nuevos arrancan vacíos: hay que mover particiones con un `KafkaRebalance` (Cruise Control) o con `kafka-reassign-partitions.sh`. Para quitar brokers, primero hay que vaciarlos; Strimzi bloquea la reducción si el broker aún tiene particiones.

**¿Cómo separarías controllers y brokers?**
Dos `KafkaNodePool`: uno con `roles: [controller]` (3 réplicas, poco disco) y otro con `roles: [broker]`. Así una sobrecarga o un reinicio de brokers no afecta al quórum de metadatos, y cada pool escala por separado.

**¿Qué protege de que Kubernetes saque varios brokers a la vez durante un drain de nodos?**
Strimzi crea un `PodDisruptionBudget` con `maxUnavailable: 1` por defecto, así `kubectl drain` no desaloja más de un broker a la vez. Junto con la anti-affinity, un mantenimiento de nodos nunca tumba dos réplicas.
