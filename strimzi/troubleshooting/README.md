# Troubleshooting de Kafka en Strimzi

12 averías realistas que puedes provocar en el lab y diagnosticar como en una sesión de troubleshooting en vivo. Cada una está escrita como el **ticket** que te darían, sin pistas. Las soluciones están en [SOLUCIONES.md](SOLUCIONES.md): no lo abras hasta haberlo intentado.

```bash
./strimzi/scripts/up.sh                        # lab levantado
./strimzi/troubleshooting/break.sh random      # rompe algo al azar, sin decirte qué
# ... diagnostica y arregla ...
./strimzi/troubleshooting/break.sh reveal      # si te rindes
./strimzi/troubleshooting/reset.sh             # vuelve al estado bueno
```

`break.sh 07` rompe un escenario concreto; `break.sh list` los lista.

Para practicar con presión real: ponte un cronómetro de 15 minutos y **di en voz alta** lo que miras y por qué. En la entrevista importa tanto el razonamiento como llegar a la causa.

---

## Metodología: de arriba abajo

Sigue siempre el mismo orden. Es lo que el entrevistador quiere ver: un método, no comandos al azar.

| # | Capa | Pregunta | Comandos |
|---|------|----------|----------|
| 1 | **Recursos Strimzi** | ¿Qué dice el operador del estado deseado? | `kubectl -n kafka get kafka,kafkanodepool,kafkatopic` · `kubectl -n kafka describe kafka kafka-lab` (mira `Conditions` y `Status`) · `kubectl -n kafka get kafka kafka-lab -o jsonpath='{.status.conditions}'` |
| 2 | **Operador** | ¿Está vivo? ¿Qué intenta hacer y qué le falla? | `kubectl -n kafka get deploy` · `kubectl -n kafka logs deploy/strimzi-cluster-operator --tail=100` · `kubectl -n kafka logs deploy/kafka-lab-entity-operator -c topic-operator` |
| 3 | **Kubernetes** | ¿Los pods están programados, arrancan, pasan probes? | `kubectl -n kafka get pods -o wide` · `kubectl -n kafka describe pod <pod>` · `kubectl -n kafka get events --sort-by=.lastTimestamp` · `kubectl get nodes` · `kubectl -n kafka logs <pod> --previous` |
| 4 | **Kafka** | ¿Quórum, líderes, ISR y grupos están bien? | `kafka-cli.sh kafka-metadata-quorum.sh describe --status` · `kafka-cli.sh kafka-topics.sh --describe --under-replicated-partitions` · `kafka-cli.sh kafka-topics.sh --describe --unavailable-partitions` · `kafka-cli.sh kafka-consumer-groups.sh --describe --group <g>` |
| 5 | **Red y clientes** | ¿Llega el cliente? ¿Recibe metadatos correctos? | `kubectl -n kafka get svc` · `kubectl -n kafka get networkpolicy` · `kubectl -n kafka get kafka kafka-lab -o jsonpath='{.status.listeners}'` · el error exacto del cliente |

(`kafka-cli.sh` = `./strimzi/scripts/kafka-cli.sh`)

Reglas que te ahorran tiempo:
- **Lee el `status` del recurso antes que nada.** Strimzi suele decir exactamente qué falla en `conditions[].message`.
- **Separa plano de control y plano de datos.** Que el operador esté roto no significa que Kafka lo esté (y al revés). Pruébalo produciendo un mensaje.
- **Pregunta qué cambió.** Casi todos los incidentes empiezan con un cambio: `kubectl -n kafka get kafka kafka-lab -o yaml` y compara con `strimzi/manifests/`. En la vida real, `git log` del repo GitOps.
- **No arregles a ciegas.** Antes de tocar nada, di cuál es tu hipótesis y qué esperas ver si es cierta.

---

## Los tickets

### 01. "Hemos subido la versión y el cluster no reconcilia"
> Un compañero ha cambiado algo en el `Kafka` para "estar al día". Desde entonces `kubectl get kafka` muestra `READY` vacío o `False`. Los brokers siguen funcionando. ¿Qué pasa y cómo lo arreglas?

### 02. "Un broker no arranca tras un mantenimiento de nodos"
> Infra ha estado haciendo mantenimiento en los nodos de Kubernetes. Un pod de Kafka lleva un rato sin arrancar. El cluster funciona con dos brokers. ¿Por qué no arranca y por qué Kubernetes no lo lleva a otro nodo?

### 03. "Tras ajustar memoria, un broker reinicia en bucle"
> Alguien ha "optimizado" los recursos del node pool para ahorrar. Un broker está en `CrashLoopBackOff`, los otros dos siguen con la configuración antigua. ¿Qué ha pasado, por qué no se han reiniciado los tres y cómo lo arreglas?

### 04. "Desde fuera del cluster, parte de los mensajes dan timeout"
> Las aplicaciones del portátil (`scripts/producer.py`) conectan, pero parte de los mensajes fallan con timeout; otros entran bien. Las aplicaciones dentro de Kubernetes funcionan. Prueba: `python scripts/producer.py --topic orders --count 30`.

### 05. "Hemos creado dos topics y ninguno existe"
> Un equipo ha aplicado dos `KafkaTopic` (`invoices` e `invoices-audit`). Ninguno aparece en `kafka-topics.sh --list`. Dicen que el YAML "es igual que el de orders".

### 06. "Cambiamos la retención por defecto y no se aplica"
> Se cambió `log.retention.ms` en el `Kafka` hace un rato. `kafka-configs.sh --describe --entity-type brokers --entity-default` no muestra el cambio. Nadie ve errores.

### 07. "Los topics nuevos no se crean"
> Se aplicó el `KafkaTopic` `audit-log` y no se crea. No tiene `status`. Producir y consumir en `orders` funciona.

### 08. "Un cambio de config lleva 10 minutos aplicándose"
> Se añadió una config de broker al `Kafka`. El rolling update no avanza y el operador parece atascado. Además, hay alertas de *under-replicated partitions*.

### 09. "Kafka UI no muestra el cluster, Kafka funciona"
> Tras un cambio "de seguridad" en el `Kafka`, la UI (http://localhost:8080) muestra el cluster offline. Producir desde el portátil y desde los brokers funciona.

### 10. "Escalamos los consumers a 3 y el throughput no mejora"
> El equipo de facturación tiene un `Deployment` `invoice-workers` con 3 réplicas consumiendo de `orders` (grupo `invoice-workers`). Acaba de cargar un lote y dice que "solo trabaja un pod". ¿Es un problema de Kafka, de Kubernetes o de la aplicación?

### 11. "Nadie puede producir y kubectl get kafka da error"
> Alertas de todo tipo. Los producers fallan, `kafka-topics.sh` se cuelga o da timeout, el `Kafka` no está `Ready`. ¿Qué ha pasado y cuál es el impacto exacto?

### 12. "Los mensajes desaparecen a los pocos segundos"
> Un consumer nuevo con `auto.offset.reset=earliest` no ve los mensajes que se produjeron hace un minuto. Prueba: `python scripts/producer.py --topic orders --count 10`, espera 5 minutos y `python scripts/consumer.py --topic orders --group check-$RANDOM`.

---

## Preguntas que suelen hacer después de arreglarlo

- ¿Cómo lo habrías detectado antes con alertas? (qué métrica, qué umbral)
- ¿Cómo evitas que vuelva a pasar? (revisión de cambios, validación en CI, políticas)
- ¿Cuál era el impacto real para los clientes mientras duraba?
- Si fuera producción, ¿qué harías primero: mitigar o encontrar la causa?
