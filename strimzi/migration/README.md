# Lab: migración ZooKeeper → KRaft y upgrade a Kafka 4 con Strimzi

Partes de un cluster "heredado" y lo llevas hasta la versión actual, sin parar el tráfico:

```
Strimzi 0.45.1 + Kafka 3.9.1 + ZooKeeper + API v1beta2          (fase 0)
  │  migración a KRaft con el operador                           (fases 1-3)
  ▼
Strimzi 0.45.1 + Kafka 3.9.1 + KRaft
  │  upgrade de operador / Kafka / metadata.version alternando   (fases 4-9)
  │  + conversión de la API v1beta2 -> v1                        (fase 6)
  ▼
Strimzi 1.2.0  + Kafka 4.3.1 + KRaft + API v1
```

Durante todo el proceso, un producer (20 msg/s, `acks=all`) y un consumer autenticados con SCRAM y ACLs siguen funcionando. Si algo provoca indisponibilidad, lo verás en sus logs.

---

## Por qué este camino (lo que te van a preguntar)

**Kafka 4.0 eliminó ZooKeeper.** No se puede actualizar un cluster ZooKeeper directamente a 4.x: primero hay que migrarlo a KRaft con una versión **3.x puente** (3.9 es la última y la recomendada), y luego actualizar.

**Strimzi 0.45 es la última versión con ZooKeeper.** Desde 0.46 el operador solo gestiona clusters KRaft. Así que la migración se hace con 0.45, y solo después se puede actualizar el operador.

**Cada operador soporta pocas versiones de Kafka.** No puedes saltar directamente de 0.45 a 1.2: Kafka 3.9.1 no está soportado en 1.2. Hay que **alternar**: operador → Kafka → operador → Kafka, de forma que la versión de Kafka en uso siempre esté soportada por el operador instalado. Matriz real, sacada de los charts:

| Strimzi | Kafka soportado | Hitos |
|---------|-----------------|-------|
| 0.45.1 | 3.8.0, 3.8.1, 3.9.0, 3.9.1 | Última con ZooKeeper. Aquí se migra. |
| 0.46.x, 0.47.0 | 3.9.0, (3.9.1 en 0.47), 4.0.0 | Solo KRaft. Puente 3.9 → 4.0. |
| 0.48.0 | 4.0.0, 4.1.0 | |
| 0.49.x, 0.50.0 | 4.0.x, 4.1.x | Aparece la API `v1` y la herramienta de conversión. |
| 0.51.0, 1.0.0 | 4.1.x, 4.2.0 | 1.0: **solo** API `v1`. |
| 1.1.0 | 4.2.x, 4.3.0 | |
| 1.2.0 | 4.2.x, 4.3.x | |

Camino elegido (el más corto que respeta la matriz):

| Fase | Operador | Kafka | metadata.version |
|------|----------|-------|------------------|
| 0-3 | 0.45.1 | 3.9.1 (ZK → KRaft) | 3.9 |
| 4 | **0.47.0** | 3.9.1 | 3.9 |
| 5 | 0.47.0 | **4.0.0** | 3.9 → **4.0** |
| 6 | **0.50.0** + API v1 | 4.0.0 | 4.0 |
| 7 | 0.50.0 | **4.1.1** | **4.1** |
| 8 | **1.0.0** | **4.2.0** | **4.2** |
| 9 | **1.2.0** | **4.3.1** | **4.3** |

**Versión de software vs `metadata.version`.** Subir `spec.kafka.version` cambia los binarios (rolling update, reversible mientras no subas la `metadata.version`). Subir `metadataVersion` activa las funcionalidades nuevas en el log de metadatos y **no tiene vuelta atrás**. Por eso se hacen en dos pasos: primero binarios, se verifica, luego `metadata.version`.

---

## Requisitos

- El lab principal apagado (`./strimzi/scripts/down.sh` o pausado): este necesita unos 6 GB durante la migración.
- `kind`, `kubectl`, `curl` y Java 17+ (para la herramienta de conversión de la fase 6).
- Unos 60-90 minutos para hacerlo entero. Cada rolling update tarda unos minutos.

Scripts (`./strimzi/migration/scripts/`):

| Script | Para qué |
|--------|----------|
| `up.sh` | Fase 0: cluster kind + Strimzi 0.45.1 + Kafka ZK + tráfico |
| `status.sh` | Foto del estado: versiones, METADATA STATE, pods, CRDs, errores de tráfico, lag |
| `baseline.sh <nombre>` / `baseline.sh diff A B` | Captura y compara topics (con TopicId), configs, ACLs, usuarios SCRAM y offsets |
| `install-operator.sh <ver>` | Instala o actualiza el operador, comprobando antes la matriz de versiones, ZooKeeper y CRDs |
| `convert-api.sh ...` | Herramienta oficial de conversión v1beta2 → v1 |
| `kafka-cli.sh <tool> ...` | CLI de Kafka en un broker |
| `down.sh` | Borra todo |

Atajos para este documento:
```bash
alias km='kubectl --context kind-kafka-mig -n kafka'
alias kmcli='./strimzi/migration/scripts/kafka-cli.sh'
S=./strimzi/migration/scripts
```

**Antes de cada fase ejecuta `$S/status.sh` y después compara.** Es la disciplina que se espera de un SRE: comprobar antes, cambiar, verificar.

---

## Fase 0. Cluster heredado con ZooKeeper

```bash
$S/up.sh
km get kafka mig            # columna METADATA STATE = ZooKeeper
km get pods                 # mig-zookeeper-0, mig-broker-0..2, entity operator, traffic-*
km logs -f deploy/traffic-producer    # "100 records sent, 20.0 records/sec..." cada 5 s
```

### Pre-checks de la migración (hazlos en voz alta)

```bash
kmcli kafka-topics.sh --describe --under-replicated-partitions   # vacío
kmcli kafka-acls.sh --list                                       # ACLs de orders-app
kmcli kafka-configs.sh --describe --entity-type users            # credencial SCRAM de orders-app
km get pvc                                                       # NO debe haber data-mig-controller-*
$S/baseline.sh before
```

Checklist:
- [ ] Strimzi ≥ 0.40 y Kafka ≥ 3.7 (aquí 0.45.1 y 3.9.1).
- [ ] Brokers definidos en un `KafkaNodePool` y anotación `strimzi.io/node-pools: enabled`.
- [ ] Cluster sano: sin URP, `Kafka` en `Ready`, sin rebalanceos de Cruise Control en curso.
- [ ] No quedan PVCs de controllers de un intento anterior.
- [ ] Recursos suficientes: durante la migración conviven ZooKeeper, controllers y brokers.
- [ ] Línea base guardada.
- [ ] Plan de rollback claro (fase 1b) y punto de no retorno identificado (fase 2).

---

## Fase 1. Controllers KRaft y migración de metadatos

```bash
km apply -f strimzi/migration/manifests/10-controller-pool.yaml
km annotate kafka mig strimzi.io/kraft=migration --overwrite   # inmediatamente después
km get kafka mig -w     # observa METADATA STATE
```

Lo que pasa, estado a estado (`status.kafkaMetadataState`):

| Estado | Qué hace el operador | Qué verificar |
|--------|----------------------|---------------|
| `ZooKeeper` → `KRaftMigration` | Arranca los controllers (`mig-controller-3..5`) en modo migración, conectados a ZooKeeper. Hace rolling de los brokers para que se registren en los controllers. Los controllers copian los metadatos de ZooKeeper. | `km get pods -w`: controllers `Running`, brokers reiniciándose de uno en uno. Logs del producer: errores transitorios como mucho. |
| `KRaftDualWriting` | KRaft es la fuente de verdad, pero los controllers siguen escribiendo también en ZooKeeper (*dual write*). Segundo rolling de brokers. | `kmcli kafka-metadata-quorum.sh describe --status` ya funciona: líder entre 3, 4, 5. |
| `KRaftPostMigration` | Los brokers ya funcionan en KRaft. ZooKeeper sigue existiendo y recibiendo escrituras. **Último estado con rollback posible.** | Las verificaciones de abajo. |

Verificación en `KRaftPostMigration`:
```bash
$S/status.sh
kmcli kafka-metadata-quorum.sh describe --status        # LeaderId en {3,4,5}, CurrentVoters [3,4,5]
kmcli kafka-metadata-quorum.sh describe --replication   # los brokers 0-2 aparecen como observers
kmcli kafka-features.sh describe                        # metadata.version
$S/baseline.sh post-migration && $S/baseline.sh diff before post-migration
```

> **Punto de decisión.** Aquí, en un cluster real, se dejaría el cluster unas horas o días en `KRaftPostMigration` vigilando métricas antes de seguir. Si algo va mal, aún se puede volver a ZooKeeper.

### Fase 1b (opcional, muy recomendable). Practicar el rollback

```bash
km annotate kafka mig strimzi.io/kraft=rollback --overwrite
km get kafka mig -w                       # vuelve a KRaftDualWriting (rolling de brokers)
km delete kafkanodepool controller        # con deleteClaim: true borra sus PVCs
km get pvc                                # comprueba que no quedan data-mig-controller-*
km annotate kafka mig strimzi.io/kraft=disabled --overwrite
km get kafka mig -w                       # vuelve a ZooKeeper
```
Después repite la fase 1. Si la segunda migración no arranca, mira los logs del operador: tras un rollback hay que borrar el znode `/migration` de ZooKeeper (consulta la sección *Rolling back a migration* de la documentación de Strimzi 0.45).

**En la entrevista:** el rollback solo es posible antes de `strimzi.io/kraft=enabled`. Con `deleteClaim: false`, los PVCs de los controllers quedan huérfanos y hacen fallar la siguiente migración.

---

## Fase 2. Finalizar: KRaft (punto de no retorno)

```bash
km annotate kafka mig strimzi.io/kraft=enabled --overwrite
km get kafka mig -w      # KRaftPostMigration -> PreKRaft -> KRaft
km get pods -w           # rolling de controllers (sin modo migración); ZooKeeper desaparece
```
- `PreKRaft`: el operador desactiva la migración en los controllers y borra los recursos de ZooKeeper.
- `KRaft`: terminado. **Ya no hay vuelta a ZooKeeper.**

---

## Fase 3. Limpieza del spec (GitOps)

El cluster ya es KRaft, pero tu fichero aún describe uno con ZooKeeper. Edita `manifests/00-kafka-zk.yaml`:
1. Borra la sección `spec.zookeeper`.
2. Borra `inter.broker.protocol.version` de `spec.kafka.config` (y `log.message.format.version` si estuviera).
3. Deja la anotación `strimzi.io/kraft: enabled`. Si la dejas en `disabled` y aplicas, el operador avisará: es el típico *drift* entre Git y el cluster.
4. Fija la `metadataVersion` actual para que no cambie sin querer en upgrades: `spec.kafka.metadataVersion: "3.9"` (mira el valor en `status.kafkaMetadataVersion`).

```bash
km apply -f strimzi/migration/manifests/00-kafka-zk.yaml   # provoca un rolling (cambia la config)
$S/status.sh
$S/baseline.sh kraft && $S/baseline.sh diff before kraft
```
Esperado: mismos TopicIds, ACLs, usuarios SCRAM y configs. Los offsets no han retrocedido. Cero mensajes perdidos con `acks=all`.

---

## Fase 4. Operador 0.45.1 → 0.47.0

```bash
FORCE=0 $S/install-operator.sh 0.47.0
km get pods -w          # rolling de todo con las imágenes de 0.47 (aún Kafka 3.9.1)
$S/status.sh
```
Prueba también el error clásico: ejecútalo **en la fase 0** (sin migrar). El script te frena; con `FORCE=1` verás qué hace un operador sin soporte de ZooKeeper ante un cluster ZooKeeper (escenario M1).

**Nota Helm:** si el operador se instala con Helm, `helm upgrade` **no actualiza las CRDs** (solo las instala la primera vez). Hay que aplicarlas aparte, desde el YAML `strimzi-crds-<ver>.yaml` de la release, antes del `helm upgrade`. Es una de las causas más típicas de upgrades rotos.

---

## Fase 5. Kafka 3.9.1 → 4.0.0

Pre-checks específicos de Kafka 4.0:
- Clientes: 4.0 elimina las versiones antiguas del protocolo (KIP-896). Los clientes deben ser ≥ 2.1. Los de este lab son 3.9.1.
- Configs eliminadas o deprecadas en 4.0: revisa que no quede `inter.broker.protocol.version` ni `log.message.format.version` (fase 3).
- `metadataVersion` fijada a `3.9`, para que el cambio de binarios sea reversible.

```bash
# En 00-kafka-zk.yaml: spec.kafka.version: 4.0.0   (metadataVersion sigue en "3.9")
km apply -f strimzi/migration/manifests/00-kafka-zk.yaml
km get pods -w          # rolling: primero controllers, luego brokers
$S/status.sh            # status.kafkaVersion = 4.0.0, kafkaMetadataVersion = 3.9-IVx
```
Verifica tráfico y URP. Cuando estés satisfecho, sube la `metadata.version`:
```bash
# spec.kafka.metadataVersion: "4.0"
km apply -f strimzi/migration/manifests/00-kafka-zk.yaml   # sin rolling: se aplica vía Admin API
kmcli kafka-features.sh describe
```

---

## Fase 6. Preparar la API v1: KafkaUser, operador 0.50.0 y conversión

**6.1 Antes de instalar 0.49-0.51, convierte `operation` → `operations` en los `KafkaUser`.** La documentación de la herramienta de conversión lo exige explícitamente. Si no lo haces, el User Operator nuevo no interpreta bien esas ACLs (escenario M4: el consumer empieza a fallar por autorización).

```bash
# En 02-topics-users.yaml: cambia
#   operation: Read         ->   operations: [Read]
km apply -f strimzi/migration/manifests/02-topics-users.yaml
kmcli kafka-acls.sh --list      # las ACLs siguen iguales
```

**6.2 Operador 0.50.0**
```bash
$S/install-operator.sh 0.50.0
```

**6.3 Convertir a v1.** Primero los ficheros (Git es la fuente de verdad), luego los objetos del cluster y por último las CRDs:
```bash
kubectl config use-context kind-kafka-mig
for f in strimzi/migration/manifests/0*.yaml strimzi/migration/manifests/10-*.yaml; do
  $S/convert-api.sh convert-file --file "$f" --in-place
done
# Revisa qué ha cambiado (apiVersion, campos eliminados). Si el repo está en Git: git diff strimzi/migration/manifests/
cat strimzi/migration/manifests/00-kafka-zk.yaml
$S/convert-api.sh convert-resource --namespace kafka
$S/convert-api.sh crd-upgrade
$S/status.sh                                 # CRD almacenadas = ["v1"]
```
Desde aquí solo se pueden usar campos de la API v1.

---

## Fase 7. Kafka 4.0.0 → 4.1.1

```bash
# version: 4.1.1   -> apply, rolling, verificar
# metadataVersion: "4.1"   -> apply, verificar
```

## Fase 8. Operador 0.50.0 → 1.0.0 y Kafka 4.1.1 → 4.2.0

```bash
$S/install-operator.sh 1.0.0     # comprueba que las CRDs ya están en v1
# version: 4.2.0 -> apply, verificar ; metadataVersion: "4.2" -> apply
```

## Fase 9. Operador 1.0.0 → 1.2.0 y Kafka 4.2.0 → 4.3.1

```bash
$S/install-operator.sh 1.2.0
# version: 4.3.1 -> apply, verificar ; metadataVersion: "4.3" -> apply
$S/baseline.sh final && $S/baseline.sh diff before final
```

Final: Strimzi 1.2.0, Kafka 4.3.1, KRaft, API v1, mismos topics, ACLs y usuarios, y el tráfico sin pérdidas.

---

## Escenarios de fallo de la migración

Provócalos a propósito y diagnostícalos con `status.sh`, `km describe kafka mig` y los logs del operador.

| # | Qué haces | Qué deberías observar | Lección |
|---|-----------|-----------------------|---------|
| M1 | En la fase 0, `FORCE=1 $S/install-operator.sh 0.47.0` | El `Kafka` deja de estar `Ready`: el operador nuevo no soporta clusters ZooKeeper y no reconcilia. Los brokers **siguen sirviendo tráfico**. Recuperación: `FORCE=1 $S/install-operator.sh 0.45.1`. | Termina la migración antes de actualizar el operador. El operador caído o en error no corta los datos. |
| M2 | En la fase 0, `km annotate kafka mig strimzi.io/kraft=enabled --overwrite` (saltándote `migration`) | El operador no cambia de estado; aparece un warning o error de transición no válida en `conditions` y en los logs. | La migración es una máquina de estados; no se puede saltar pasos. |
| M3 | En la fase 7, pon `version: 4.2.0` con el operador 0.50.0 | `NotReady` con un mensaje de versión no soportada. Nada se reinicia. | El operador valida contra su matriz antes de actuar. |
| M4 | Sáltate el paso 6.1 (deja `operation` singular) e instala 0.50.0 | Revisa `kmcli kafka-acls.sh --list` y los logs de `traffic-consumer`: si se pierde la ACL de lectura, aparece `TOPIC_AUTHORIZATION_FAILED` / `GROUP_AUTHORIZATION_FAILED` y el lag crece. | Lee las notas de upgrade de **cada** versión intermedia, no solo de la final. |
| M5 | Antes de `crd-upgrade`, `FORCE=1 $S/install-operator.sh 1.0.0` | El API server rechaza las CRDs nuevas: `storedVersions` contiene `v1beta2`, que ya no existe en la CRD. El operador viejo sigue funcionando. | Las CRDs tienen su propio ciclo de vida; `storedVersions` bloquea eliminar versiones. |
| M6 | En la fase 1, pon `deleteClaim: false` en el pool de controllers, haz rollback (1b) y vuelve a migrar | La segunda migración falla: los controllers arrancan con metadatos viejos de sus PVCs. Hay que borrar `data-mig-controller-*` a mano. | Limpieza completa en el rollback. |
| M7 | Sube `metadataVersion` y luego intenta bajarla | El operador o Kafka rechazan el downgrade. | `metadata.version` es el verdadero punto de no retorno de cada upgrade. |

---

## Preguntas de entrevista sobre la migración

**¿Por qué no se puede ir de Kafka 3.x con ZooKeeper directamente a 4.0?**
4.0 no tiene código de ZooKeeper. La migración necesita brokers y controllers que hablen ambos mundos durante un tiempo (*dual write*), y eso solo existe en 3.x (de 3.4 a 3.9; 3.9 es la versión puente recomendada).

**¿Qué es el dual write y para qué sirve?**
Durante la migración, los controllers KRaft son la fuente de verdad, pero siguen escribiendo cada cambio también en ZooKeeper. Así, si hay que hacer rollback, ZooKeeper está al día.

**¿Cuál es el punto de no retorno?**
Dos: pasar a `strimzi.io/kraft=enabled` (finalizar la migración; ZooKeeper se borra) y, en cada upgrade, subir `metadata.version`.

**¿Por qué controllers dedicados en la migración?**
Los brokers existentes funcionan en modo ZooKeeper y no pueden ser controllers KRaft a la vez durante la migración. Strimzi exige un pool aparte con rol `controller`. Además, separar controllers es la recomendación para producción.

**¿Qué pasa con las ACLs y las credenciales SCRAM?**
Se migran con los metadatos (topics, configs, ACLs, SCRAM, cuotas). Hay que verificarlo, como hace aquí `baseline.sh` con un diff.

**¿Cómo demuestras que no se ha perdido nada?**
Comparando antes y después los TopicIds (si cambian, el topic se ha recreado), las configs, las ACLs, los usuarios y los offsets de los consumer groups. Además, con un tráfico de prueba `acks=all` sin errores no recuperables y con el lag estable.

**¿Cómo planificarías esto en producción?**
1. Ensayo en un entorno idéntico.
2. Ventana de cambio y comunicación a los equipos clientes.
3. Pre-checks (salud, URP, capacidad, versiones de clientes).
4. Migración hasta `KRaftPostMigration` y periodo de observación con alertas.
5. Finalización.
6. Upgrades por pasos, cada uno con su verificación y su criterio de rollback.
7. Actualizar runbooks y alertas: ya no hay métricas de ZooKeeper, y aparecen las del quórum KRaft.

**¿Qué métricas vigilas durante la migración?**
URP y under-min-ISR, latencia de produce (p99), errores de los clientes, lag de los consumers, estado del quórum (`kafka.controller` / `raft-metrics`: líder, lag de los followers), *offline partitions* y la propia condición del recurso `Kafka`.
