# Sistema distribuido tolerante a fallos para agricultura inteligente

**Guía de exposición · Programación Distribuida y Aplicada · BUAP**

**Idea principal:** si se pierde la conexión, una lectura puede quedar guardada cerca de su origen. Si además se replicó, otro Gateway puede entregar esa misma lectura sin cambiar su identidad.

## Índice

1. [Problema, objetivos y alcance](#1-problema-objetivos-y-alcance)
2. [De la propuesta al prototipo](#2-de-la-propuesta-al-prototipo)
3. [Nodos, topología y despliegue](#3-nodos-topología-y-despliegue)
4. [De la medición a la alerta](#4-de-la-medición-a-la-alerta)
5. [Fallos, reintentos y efectos únicos](#5-fallos-reintentos-y-efectos-únicos)
6. [Evaluación y resultados](#6-evaluación-y-resultados)
7. [Guía de demostración](#7-guía-de-demostración)
8. [Preguntas del profesor](#8-preguntas-del-profesor)
9. [Conclusiones y referencias](#9-conclusiones-y-referencias)

## 1. Problema, objetivos y alcance

En agricultura inteligente se pueden usar sensores para observar cambios en la temperatura o la humedad. Los eventos producidos pueden llegar de forma continua, pero la conectividad de una parcela no siempre es estable. Si se envía una lectura una sola vez y no se guarda una copia, una interrupción puede impedir que llegue al sistema que genera las alertas. Si se reenvía sin control, una sola lectura puede producir varias filas y alertas.

**Objetivo general.** Construir un prototipo que reciba, procese y almacene eventos agrícolas simulados, y que pueda recuperar eventos existentes después de una interrupción.

**Objetivos específicos.** Simular mediciones periódicas; comunicar procesos por TCP y Gateways directamente por P2P; conservar y replicar pendientes; confirmar y reintentar envíos; evitar efectos repetidos en el modo resiliente; comparar el comportamiento en tres configuraciones observables.

**Alcance.** Tres Gateways configurables y un servidor, cada uno con interfaz o modo sin ventanas. No se incluyen sensores físicos, servicios externos de mensajería, orquestación de contenedores, consenso ni alta disponibilidad central. Las reglas son ejemplos de programación, no recomendaciones para cultivos.

## 2. De la propuesta al prototipo

El [documento original](../Equipo%20FX%20Streaming_Distribuido_Agricultura_Inteligente.pdf), figura 1 y secciones 8–11, propone un proyecto de investigación de diez meses. El siguiente esquema resume sus capas conceptuales; las tecnologías se presentan como opciones, no como un despliegue ya realizado.

```mermaid
flowchart LR
    A["Sensores físicos o simulados"] --> B["Gateway Edge: buffer local y MQTT"]
    B --> C["Infraestructura de streaming"]
    C --> D["Reglas, alertas y agregación"]
    D --> E["Series temporales y réplica en nube"]
```

En un despliegue físico, un transductor mide una propiedad. Un **ESP32** puede leer la señal, convertirla en un valor y transmitirla por Wi-Fi. Un **Gateway Edge**, por ejemplo un equipo con almacenamiento local, puede recibir varias mediciones, conservarlas y conectarse al procesamiento central. Un microcontrolador no es necesariamente un Gateway: puede limitarse a actuar como productor. **Edge Computing** acerca al origen funciones que de otro modo dependerían del centro; aquí se conservan y replican las lecturas en el borde, pero las reglas se evalúan en el servidor.

| Tecnología de la propuesta | Función y decisión para el prototipo |
| --- | --- |
| ESP32 | Adquiere y transmite lecturas físicas. `SensorSimulator` permite repetir pruebas sin hardware. |
| MQTT y Mosquitto | MQTT define publicación y suscripción; Mosquitto es un **broker**, el intermediario que entrega mensajes entre clientes. Se usan conexiones TCP directas para observar y explicar la comunicación entre pares sin broker. |
| Kafka y Redpanda | Plataformas de registro persistente y distribuido, con particiones y relectura. Para el alcance inicial se usan SQLite y reenvíos de Java; no se reproducen sus registros distribuidos ni sus garantías. |
| Apache Flink | Procesa flujos, ventanas, tiempo de evento y estado recuperable. Las reglas por evento se implementan en Java, sin ventanas ni checkpoints distribuidos. |
| InfluxDB y TimescaleDB | InfluxDB es una base orientada a series temporales; TimescaleDB extiende PostgreSQL para ese fin. PostgreSQL convencional es suficiente para las consultas por intervalo, UUID y sensor. |
| Docker y k3s | Docker empaqueta y ejecuta contenedores; k3s es una distribución ligera de Kubernetes para administrarlos. Se utilizan JAR y procesos locales para reducir requisitos de instalación. |

```mermaid
flowchart LR
    S["Sensores simulados"] --> G["Gateway Java"]
    G --- L[("Buffer SQLite")]
    G <-->|"TCP P2P"| O["Otro Gateway"]
    O --- M[("Otro SQLite")]
    G --> P["Servidor Java"]
    O --> P
    P --> D[("PostgreSQL")]
```

Maven multimódulo deja un único contrato en `common`. `gateway` y `server` dependen de él; compartir código de serialización no significa compartir JVM o memoria. Java 22 da acceso a sockets y executors estándar, JDBC comunica con las bases y Swing con FlatLaf muestra el estado sin exigir un navegador. Jackson convierte el contrato a JSON y Logback registra los pasos para seguir un UUID.

```mermaid
flowchart TB
    G["gateway: nodos de borde"] --> C["common: modelo y protocolo"]
    P["server: procesamiento"] --> C
```

## 3. Nodos, topología y despliegue

Un **sistema distribuido** reúne componentes independientes que colaboran intercambiando mensajes. Un **proceso** es una ejecución del programa con su propia memoria y recursos. Un **nodo** es una instancia participante identificable, como Gateway A. En este prototipo cada nodo de aplicación es un proceso Java; PostgreSQL es otro servicio. **Concurrencia** significa atender varias tareas que se solapan dentro de un proceso, mientras que **distribución** implica coordinar varios procesos comunicados por red.

En **cliente-servidor**, el Gateway abre la conexión al servidor central; el servidor escucha y procesa. En **P2P** los Gateways tienen el mismo papel frente a sus pares: cualquiera puede iniciar y recibir conexiones. La **malla completa** tiene un enlace posible entre cada par. El centro no administra la malla y puede estar apagado mientras los Gateways comparten datos.

```mermaid
flowchart LR
    A["Gateway A"] <--> B["Gateway B"]
    B <--> C["Gateway C"]
    C <--> A
```

Las direcciones no están fijadas en los JAR. `GatewayConfiguration` utiliza `peer.<ID>.host` y `peer.<ID>.port`; `PeerReplicationService` comprueba disponibilidad con `PING`. UDP multicast habría permitido anunciar nodos, pero exigiría resolver interfaces y restricciones de la LAN. No es necesario para que conexiones unicast directas sean P2P.

```mermaid
flowchart TB
    subgraph Equipo["Una computadora: interfaz 127.0.0.1"]
        A["Proceso A · 5001"] <--> B["Proceso B · 5002"]
        B <--> C["Proceso C · 5003"]
        C <--> A
        A & B & C --> P["Proceso servidor · 6000"]
        P --> D["Servicio PostgreSQL · 5432"]
    end
```

```mermaid
flowchart LR
    A["Equipo 1: Gateway A + SQLite"] <--> B["Equipo 2: Gateway B + SQLite"]
    A <--> C["Equipo 3: Gateway C + SQLite"]
    B <--> C
    A & B & C --> D["Equipo 4: servidor y PostgreSQL"]
```

En LAN se usan IP alcanzables para los destinos y se abren solo los puertos de aplicación a los equipos participantes. `0.0.0.0` permite escuchar en todas las interfaces; no se usa para conectarse. Verifique firewall y aislamiento Wi-Fi. Los ensayos documentados usan loopback, no equipos separados.

## 4. De la medición a la alerta

Un **evento** representa algo que ocurrió y tiene identidad y hora propias. `AgriculturalEvent` conserva UUID, sensor, Gateway de origen, ejecución, temperatura, humedad del aire, humedad del suelo e `Instant` de generación en UTC. `SensorSimulator.generateMeasurements` crea un UUID una vez y utiliza una secuencia pseudoaleatoria por sensor. Las propiedades controlan cantidad, intervalo y semilla; el valor inicial es cinco sensores cada dos segundos por Gateway.

Un **socket** es el extremo que utiliza un proceso para comunicarse por red. `TcpListener` acepta conexiones y `TcpExchange.sendMessage` abre una por solicitud. **TCP** entrega un flujo de bytes en orden dentro de esa conexión, pero no crea un orden global entre conexiones ni sabe si se guardó una lectura. NDJSON delimita cada objeto JSON con un salto de línea. `Message` identifica emisor, ejecución, modo, tipo, UUID y, cuando corresponde, evento.

| Mensaje | Qué permite explicar |
| --- | --- |
| `EVENT` → `ACK` | Envío y confirmación definitiva después de guardar en PostgreSQL. |
| `REPLICATE` → `REPLICA_ACK` | Copia de un Gateway a otro; no significa procesamiento central. |
| `DELIVERED` → `DELIVERED_ACK` | Aviso que permite dejar de reenviar una copia; también se guarda antes de una réplica tardía. |
| `PING` → `PONG` | Respuesta de un proceso compatible, no prueba de persistencia central. |
| `ERROR` | Rechazo; no sustituye a una confirmación. |

Un **buffer** retiene trabajo pendiente. En `BUFFERED` y `RESILIENT`, `EventBuffer.store` escribe en la base SQLite del Gateway antes de transmitir. **Store-and-forward** significa guardar primero y reenviar cuando se pueda. **Backlog** es la cantidad de eventos en espera; no equivale a eventos perdidos. SQLite vive junto al Gateway y funciona sin que alcancen al servidor. PostgreSQL centraliza consultas y protege las transacciones entre mediciones y alertas.

```mermaid
flowchart TB
    A["Generar lectura y UUID"] --> B["Guardar pendiente en SQLite si el modo lo usa"]
    B --> C["Enviar EVENT por TCP"]
    C --> D["Validar ejecución y medición"]
    D --> E["Evaluar reglas de alerta"]
    E --> F["Transacción PostgreSQL"]
    F --> G["ACK después del commit"]
```

El **procesamiento de streaming** actúa mientras llegan los eventos, no espera a que termine un archivo de entrada como en un procesamiento por lotes. `AlertRules.evaluate` comprueba si el suelo está por debajo de 30 %, la temperatura por encima de 35 °C o el aire por debajo de 30 %. Cada condición genera una alerta independiente. `PostgresEventRepository.store` une medición y alertas en la misma transacción. Se conservan la hora de origen, la de recepción y la de procesamiento; una lectura generada antes puede llegar después sin perder su timestamp.

`ScheduledExecutorService` programa sensores, reintentos y comprobaciones. Un `ExecutorService` acotado atiende conexiones. No se guarda SQLite dentro de una espera de red. Swing pinta snapshots en su propio hilo sin consultar bases ni sockets.

## 5. Fallos, reintentos y efectos únicos

Un **ACK** de aplicación indica que el trabajo definitivo terminó. Si no llega, el Gateway distingue entre «confirmado» y «no confirmado», no entre «se perdió» y «seguro que no se procesó». `GatewayService.deliverEvents` reenvía con el mismo UUID; `Message.confirms` comprueba los campos de correlación.

```mermaid
sequenceDiagram
    participant G as Gateway
    participant L as SQLite
    participant S as Servidor
    G->>L: Guardar pendiente
    G-xS: Intento con el servidor detenido
    Note over G,L: La lectura sigue guardada
    Note over S: El servidor vuelve a escuchar
    G->>S: Reintentar EVENT
    S-->>G: ACK después del commit
    G->>L: Marcar como entregado
```

**Replicar** es conservar otra copia recuperable. En `RESILIENT`, `PeerReplicationService` replica originales pendientes en paralelo a la entrega al centro. Solo el Gateway de origen replica; los receptores entregan al centro, pero no vuelven a replicar. El `REPLICA_ACK` solo se concede después de guardar SQLite. No hay elección de un reemplazo: cualquier nodo que conserva una copia puede intentar entregarla.

```mermaid
sequenceDiagram
    participant A as Gateway A
    participant B as Gateway B
    participant L as SQLite B
    participant S as Servidor
    A->>B: REPLICATE con UUID de A
    B->>L: Guardar réplica pendiente
    B-->>A: REPLICA_ACK
    Note over A: A deja de funcionar
    B->>S: EVENT con el mismo UUID
    S-->>B: ACK posterior al commit
    B->>L: Marcar réplica entregada
```

La **idempotencia** significa que repetir la operación no repite sus efectos. En `RESILIENT`, PostgreSQL arbitra dos inserciones del mismo UUID y ejecución con un índice único parcial. `ON CONFLICT ... DO NOTHING` devuelve un resultado sin una nueva fila. El trabajador puede devolver un ACK válido, pero no vuelve a insertar alertas. La decisión se conserva aunque se reinicie el proceso.

```mermaid
sequenceDiagram
    participant G as Gateway
    participant S as Servidor
    participant P as PostgreSQL
    G->>S: EVENT
    S->>P: Medición y alertas
    P-->>S: Commit exitoso
    S--xG: Se cierra la conexión sin ACK
    G->>S: Mismo EVENT, mismo UUID
    S->>P: Insertar si no existe
    P-->>S: UUID ya procesado
    S-->>G: ACK sin efectos nuevos
```

Una **semántica at-most-once** evita que este Gateway intente más de una vez el envío de un original en `DIRECT`; puede no llegar. **At-least-once** reintenta hasta obtener confirmación, siempre que sobreviva el pendiente y la conexión y el servicio se recuperen. Esto permite duplicados. La idempotencia no convierte la red en exactly-once: limita los efectos centrales del UUID dentro de su ejecución.

Un **checkpoint** es un registro de progreso recuperable. Aquí la recuperación simplificada combina pendientes y estados en SQLite con inserts confirmados en PostgreSQL. No es un snapshot consistente global. **Tolerancia a fallos** significa mantener la capacidad que todavía es posible y recuperar la que se interrumpió. Los Gateways pueden conservar eventos durante una caída central, pero el servidor y PostgreSQL son **puntos únicos de fallo** para el procesamiento definitivo.

## 6. Evaluación y resultados

| Modo | Qué cambia y qué se espera observar |
| --- | --- |
| `DIRECT` | Un intento como máximo. Puede haber originales sin confirmación tras la caída. |
| `BUFFERED` | Los pendientes sobreviven al reinicio. Puede haber dos filas después de perder un ACK. |
| `RESILIENT` | Otro Gateway puede reenviar una réplica. Los reintentos no duplican efectos centrales. |

La comparación cambia conjuntos de mecanismos, no aísla el efecto de P2P. Use un ID de ejecución nuevo por modo. Mantenga la misma cantidad de sensores, intervalos, semillas, duración y condiciones de red para una comparación controlada.

**Métricas.** Originales e intentos en Gateway; pendientes y pico muestreado en SQLite; confirmaciones por peer; solicitudes recibidas, filas procesadas, UUID únicos, alertas, efectos repetidos y duplicados descartados en el servidor. Los efectos repetidos son filas menos UUID distintos. La latencia se mide desde la generación hasta el commit exitoso observado por Java. En varias máquinas depende de relojes sincronizados. Para pérdida compare los diarios de UUID con PostgreSQL y todas las bases SQLite; permita un periodo de recuperación y no cuente como perdidos los pendientes. Mida recuperación desde que vuelve el acceso hasta el commit del último UUID del backlog previo, preferiblemente con los sensores detenidos.

**Qué se observó.** En macOS ARM64 se ejecutaron los JAR en procesos independientes. B confirmó una copia SQLite, A terminó de forma abrupta y B reenvió el mismo UUID a un receptor TCP de prueba, que omitió la primera confirmación y luego permitió completar la entrega. Se verificaron recuperación de pendientes en `BUFFERED`, ausencia de reintentos en una muestra `DIRECT` y ausencia de ACK en el servidor Java cuando no logró conectarse a PostgreSQL. Véanse los UUID y detalles en [resultados](../experiments/resultados.md).

**Qué no se midió.** No se obtuvieron resultados de persistencia positiva o latencia con PostgreSQL autenticado, porque el servicio requiere credenciales que no estaban configuradas. Tampoco se obtuvieron métricas de carga creciente, recuperación en segundos, porcentaje de pérdida, CPU, memoria, ancho de banda o red física. Los escenarios siguientes son instrucciones de demostración y sus resultados centrales son expectativas hasta ejecutarlos.

## 7. Guía de demostración

1. **Preparar las cuatro ventanas.** Inicialice la base dedicada como indica el [README](../README.md), compile, ejecute `export AGRI_MODE=RESILIENT AGRI_RUN_ID=expo-resilient` y después `scripts/start-all.sh`. Muestre la pestaña **Mediciones procesadas** del servidor y las pestañas **Eventos recientes** y **Peers configurados** de un Gateway. Espere `PostgreSQL: Disponible`. Muestre cómo aparecen alertas conforme llegan eventos. Si PostgreSQL sigue sin acceso, use la prueba reproducible de `experiments/process_check.py` para mostrar P2P sin atribuirle almacenamiento central real.
2. **Caída central y recuperación.** En el servidor pulse **Detener recepción**. Compruebe que crecen los pendientes y hay réplicas en la malla. Pause la generación en los tres Gateways, pulse **Iniciar o restablecer recepción** y observe cómo disminuye el backlog. Para una caída real del proceso, cierre la ventana y arranque `scripts/start-server.sh` con el mismo modo y ejecución exportados en la terminal. Las lecturas se conservan porque SQLite es independiente del proceso central.
3. **Desconectar solo A.** Pulse **Desconectar servidor** en A, sin detener sus sensores ni los peers. B o C pueden entregar lecturas cuyo origen es A. El servidor distingue **Origen** y **Enviado por**, y A puede recibir `DELIVERED` sin acceso directo al servidor. Pulse **Restablecer servidor**. Esta desconexión no detiene el proceso ni equivale a una partición total.
4. **Demostrar P2P ante caída de A.** Detenga la generación de B y C, detenga recepción central y deje activo A unos segundos. En B, busque una fila pendiente de origen A; en el registro de A, localice la confirmación de réplica de ese UUID. Detenga la generación de A y cierre su ventana. Para asegurar que B sea el emisor visible, cierre C o desconecte su enlace central antes de restablecer la recepción. Observe en el servidor el mismo UUID con origen A y emisor B. Esto demuestra que B no solo recibió un mensaje: pudo entregar una copia persistente sin A.
5. **Reiniciar el Gateway.** Con el servidor detenido, genere eventos, pause y cierre un Gateway. Reinícielo con su mismo `.properties`, SQLite, ejecución y modo, y compruebe los pendientes recuperados. Use una ejecución `BUFFERED` con un solo Gateway si quiere aislar la recuperación propia de SQLite de las réplicas. Restablezca recepción y observe sus confirmaciones.
6. **Perder un ACK intencionalmente.** Para aislar el efecto, use solo A y el servidor en `RESILIENT`, sin peers disponibles. Pause generación, pulse **Omitir próximo ACK** y reactive la generación un momento. Busque el UUID en el registro del servidor: aparecen primero el commit y la omisión, luego el duplicado descartado y el ACK del reintento. En la base debe haber una sola fila y a lo sumo una alerta de cada tipo para ese UUID. Si requiere observar el pendiente durante más tiempo, copie la configuración de A y aumente `retry.interval.ms` antes de iniciar. Repita en `BUFFERED` con otro ID para observar dos efectos posibles; en `DIRECT` no habrá reintento.
7. **Consultar y comparar.** Ejecute el comando siguiente con el ID y modo usados. La columna `sender_gateway_id` comprueba el relevo entre pares. Ordene por `generated_at` para consultar en orden de generación aunque los mensajes hayan llegado desordenados.

```sh
psql -v run_id=expo-resilient -v mode=RESILIENT -f database/postgresql/summary.sql
```

Para evaluar desorden e idempotencia concurrente, ejecute `PostgresIntegrationTest` con la base separada como indica el README. La prueba inserta primero la lectura con timestamp reciente y luego la anterior. Para simular acceso inválido a PostgreSQL sin detener un servicio compartido, el test en Python apunta el servidor Java a un puerto local sin servicio y verifica `ERROR`, no `ACK`.

## 8. Preguntas del profesor

| Pregunta | Respuesta breve |
| --- | --- |
| ¿Por qué es distribuido? | Las JVM no comparten memoria y se coordinan por TCP. Loopback sigue siendo comunicación de red entre procesos. |
| ¿Dónde está P2P y por qué hay un servidor? | Los Gateways intercambian directamente réplicas y avisos. El centro reúne, procesa y almacena; no coordina a los pares. |
| ¿En qué difieren Gateway y sensor? | El sensor produce una medición. El Gateway agrupa, conserva y comunica. Los sensores aquí se ejecutan dentro del Gateway por conveniencia. |
| ¿Qué pasa si cae A? | No genera nuevas lecturas. Las réplicas persistentes de B o C se pueden enviar; el SQLite de A permite recuperar al reiniciar. |
| ¿Qué pasa si caen todos los Gateways? | No se genera nada mientras estén apagados. Si queda almacenamiento recuperable, se reanuda cuando vuelva un nodo. |
| ¿Qué pasa si cae el servidor o PostgreSQL? | Se detiene el procesamiento definitivo. En los modos con buffer se conservan los eventos pendientes. Sin commit no hay ACK. |
| ¿Por qué dos tecnologías de base de datos? | SQLite es un archivo local que no depende de una conexión al centro. PostgreSQL facilita acceso concurrente, consultas y unicidad central. |
| ¿Por qué TCP no es suficiente? | Confirma el transporte, no la escritura de medición y alertas. El ACK de aplicación depende de la transacción. |
| ¿Es igual `ACK` a `REPLICA_ACK`? | No. Uno prueba entrega central; el otro, almacenamiento en otro Gateway. |
| ¿Qué pasa si se pierde un ACK? | El Gateway conserva el pendiente y reenvía en modos con buffer. El almacenamiento previo puede haber sido exitoso. |
| ¿Y si dos pares envían el mismo evento a la vez? | En `RESILIENT`, el índice parcial arbitra la carrera; se guarda una sola medición y se confirma a ambos. En `BUFFERED` el esquema permite duplicados. |
| ¿Qué evita ciclos? | Solo se replica el original propio; no se propagan réplicas ni avisos recibidos. |
| ¿Se garantiza exactly-once? | No. Puede haber varias transmisiones; se limitan a un solo efecto duradero por UUID en `RESILIENT`. |
| ¿Distribución y concurrencia son lo mismo? | No. Los workers del servidor son concurrencia; los mensajes entre JVM son distribución. |
| ¿Puede funcionar en varias computadoras? | Las propiedades permiten IP LAN para destinos y bind a una interfaz o `0.0.0.0`. Hay que habilitar conectividad; no se ha comprobado en equipos distintos. |
| ¿Por qué no multicast? | La malla se configura manualmente. Descubrir peers automáticamente no es requisito para comunicar sin coordinador. |
| ¿Qué aportaría Kafka? | Un registro distribuido con retención, relectura, particiones y consumidores desacoplados. SQLite no sustituye ese servicio. |
| ¿Qué aportaría Flink? | Estado distribuido, recuperación por checkpoints y ventanas por tiempo de evento, entre otras funciones. Las alertas del prototipo son reglas independientes. |
| ¿Por qué no se necesita broker? | La red P2P y las conexiones al servidor cubren el flujo requerido; cada nodo conoce los destinos y no depende de publicación/suscripción. |
| ¿Cuál es el límite más importante? | La replicación conserva datos existentes, no evita la indisponibilidad central ni recupera lecturas sin copia. No hay consenso ni garantías de producción. |

## 9. Conclusiones y referencias

El resultado principal es separar **conservar una lectura** de **confirmar su procesamiento**. La réplica permite tolerar la pérdida del proceso de origen si otro Gateway ya guardó una copia. Los reintentos toleran confirmaciones ausentes, pero requieren idempotencia para no repetir efectos. El prototipo muestra estos mecanismos a nivel de evento; queda pendiente ampliar la validación central, medir carga y comprobar una red física.

- [Propuesta de investigación del equipo](../Equipo%20FX%20Streaming_Distribuido_Agricultura_Inteligente.pdf), en particular la figura 1 y las secciones 8–11.
- [Java 22: redes](https://docs.oracle.com/en/java/javase/22/docs/api/java.base/java/net/package-summary.html) y [concurrencia](https://docs.oracle.com/en/java/javase/22/docs/api/java.base/java/util/concurrent/package-summary.html).
- [SQLite: WAL](https://sqlite.org/wal.html) y [PostgreSQL: INSERT y ON CONFLICT](https://www.postgresql.org/docs/18/sql-insert.html).
- [MQTT](https://mqtt.org/), [Mosquitto](https://mosquitto.org/), [Apache Kafka](https://kafka.apache.org/documentation/), [Redpanda](https://docs.redpanda.com/) y [Apache Flink](https://flink.apache.org/what-is-flink/flink-architecture/).
- [InfluxDB](https://docs.influxdata.com/), [TimescaleDB](https://docs.timescale.com/), [Docker](https://docs.docker.com/) y [k3s](https://docs.k3s.io/).
- [Arquitectura del prototipo](arquitectura.md) y [resultados reproducibles](../experiments/resultados.md).
