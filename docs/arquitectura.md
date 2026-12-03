# Arquitectura del prototipo

El sistema separa la conservación de eventos del procesamiento definitivo. En `RESILIENT`, los Gateways pueden conservar y compartir mediciones aunque el servidor esté fuera de servicio. Solo el servidor escribe en PostgreSQL. Cada nodo de aplicación es un proceso Java independiente, incluso cuando se ejecutan todos en loopback.

## Módulos y componentes

```mermaid
flowchart TB
    G["gateway: sensores, buffer y malla"] --> C["common: contrato y transporte"]
    S["server: reglas y persistencia central"] --> C
    G --- L[("SQLite por Gateway")]
    S --- P[("PostgreSQL central")]
```

| Paquete | Componentes y responsabilidad |
| --- | --- |
| `common.model`, `common.config` | `AgriculturalEvent`, `Experiment`, `ExperimentMode` y `Settings` definen las mediciones y la ejecución. |
| `common.network` | `Message`, `MessageType` y `JsonSerializer` definen el contrato. `TcpExchange.sendMessage` abre una conexión por intercambio; `TcpListener` atiende conexiones concurrentemente. |
| `gateway.config`, `gateway.simulation` | `GatewayConfiguration` valida la topología; `SensorSimulator.generateMeasurements` produce UUID, `Instant` y lecturas. |
| `gateway.service` | `GatewayService` agenda generación, entrega y métricas; `PeerReplicationService` atiende conexiones de peers y mantiene un ciclo separado por destino. |
| `gateway.persistence` | `EventBuffer` serializa el acceso a SQLite; `GenerationJournal` registra UUID originales sin actuar como buffer. |
| `server.service`, `server.processing` | `ServerService` administra la recepción y la consulta de salud; `EventProcessor.handleMessage` aplica `AlertRules`, almacena y decide el ACK. |
| `server.persistence` | `PostgresEventRepository.store` inserta medición y alertas en una transacción JDBC. |
| `gateway.view`, `server.view` | `GatewayWindow` y `ServerWindow` muestran snapshots y solicitan cambios al servicio. Las clases `GatewayApplication` y `ServerApplication` conectan las capas. |

```mermaid
flowchart LR
    A["Gateway A"] <-->|"TCP entre pares"| B["Gateway B"]
    A <-->|"TCP entre pares"| C["Gateway C"]
    B <-->|"TCP entre pares"| C
    A & B & C -->|"EVENT / ACK"| P["Servidor central"]
    P --> D[("PostgreSQL")]
```

La malla completa sale de las propiedades `peer.<ID>.host` y `peer.<ID>.port`, no del número de nodos en el código. En una malla completa cada par de Gateways se conoce mutuamente. Cada Gateway escucha y también abre conexiones; el servidor no presenta ni administra peers. `PING` distingue una dirección conocida de un enlace probado. No hay descubrimiento multicast.

## Evento y contrato de red

Cada sensor tiene su propia secuencia pseudoaleatoria reproducible. El contenido simula temperatura entre 15 y 40 °C, humedad ambiental entre 20 y 90 %, y humedad del suelo entre 10 y 80 %; los extremos superiores no se incluyen. La semilla reproduce la secuencia de lecturas, no los UUID ni los timestamps. El UUID se crea una vez con `UUID.randomUUID()`. Las copias retienen los campos originales; el emisor de la conexión puede ser otro Gateway.

El protocolo usa NDJSON en UTF-8: una línea de hasta 16 384 bytes, delimitada por `\n`, por solicitud o respuesta. Cada conexión intercambia una solicitud y una respuesta; puede cerrarse sin respuesta cuando el mensaje es inválido, se satura el receptor o se simula la pérdida de ACK. Los campos del mensaje se transmiten explícitamente; para los que no aplican se usa `null`.

```json
{"type":"EVENT","senderId":"B","runId":"demo-001","mode":"RESILIENT","eventId":"912a6109-1970-4b58-b644-9df16b1c1282","event":{"eventId":"912a6109-1970-4b58-b644-9df16b1c1282","sensorId":"A-1","originGatewayId":"A","temperature":37.4,"airHumidity":42,"soilHumidity":25,"timestamp":"2026-01-01T12:00:00Z","runId":"demo-001"},"detail":null}
```

| Solicitud | Respuesta válida | Significado |
| --- | --- | --- |
| `EVENT` | `ACK` | Commit central exitoso, también si se reconoce una entrega anterior en `RESILIENT`. |
| `REPLICATE` | `REPLICA_ACK` | Escritura local de la réplica confirmada o copia idempotente existente. El emisor debe ser el origen. |
| `DELIVERED` | `DELIVERED_ACK` | Aviso guardado en el peer; no sustituye ni se confunde con el ACK central. |
| `PING` | `PONG` | El proceso habla el protocolo y coincide en ejecución y modo; no garantiza que PostgreSQL esté disponible. |
| Solicitud incompatible | `ERROR` | No es una confirmación de entrega. |

Se validan forma, campos obligatorios, modo, ejecución e identificadores. Una confirmación debe coincidir en tipo, emisor esperado, ejecución, modo y UUID. Los peers solo aceptan identificadores configurados. La lista de IDs **no autentica** a un nodo; el diseño supone una LAN de confianza. TCP garantiza un flujo de bytes ordenado y confiable dentro de una conexión, no la finalización de una transacción. `ACK` es una confirmación de aplicación, no un reconocimiento de segmentos TCP.

## Persistencia local y recuperación

[`database/sqlite/schema.sql`](../database/sqlite/schema.sql) se empaqueta en el JAR de Gateway y se aplica de forma no destructiva al abrir SQLite en los modos con buffer. La clave `(run_id, mode, event_id)` separa ejecuciones y define la identidad local. `buffered_events` guarda valores, origen, timestamp, intentos y marcas de tiempo. `delivered_at` nulo significa **pendiente** y no nulo **entregado**. `replica_receipts` incluye además `peer_id`. `delivery_marks` conserva el aviso recibido aunque aún no exista la réplica; `delivery_notices` guarda avisos salientes por peer. No se eliminan históricos al iniciar.

Cada Gateway almacena antes de enviar. Si el acceso local falla, la generación pausa las nuevas lecturas y reintenta guardar la medición que quedó en memoria. Si el proceso termina antes de confirmar esa primera escritura, esa medición todavía no es recuperable. La selección de pendientes ordena por hora de ingreso o del último intento para dar turno a los ya intentados. Cada pasada tiene un límite; el primer fallo central termina esa pasada para no encadenar timeouts durante una caída. Los intentos se cuentan antes de salir a TCP; si el proceso termina en ese punto, un intento registrado puede no haber salido a la red. Se consulta SQLite al reiniciar sin leer el diario de originales.

```mermaid
sequenceDiagram
    participant A as Gateway A
    participant L as SQLite A
    participant B as Gateway B
    participant M as SQLite B
    participant S as Servidor
    A->>L: Guardar original pendiente
    par Replicación
        A->>B: REPLICATE con UUID original
        B->>M: Guardar réplica
        B-->>A: REPLICA_ACK
        A->>L: Registrar recibo del peer
    and Entrega al servidor
        A->>S: EVENT si hay conexión
    end
    Note over A,B: Si A falla antes del ACK central, B conserva la copia
    B->>S: EVENT con UUID de A
    S-->>B: ACK después del commit
    B->>M: Marcar entregado
```

El origen replica solo eventos originales pendientes hacia peers sin recibo confirmado. Los receptores no replican copias de terceros. Cualquiera que tenga una copia pendiente puede enviarla al servidor. En `RESILIENT`, un ACK definitivo actualiza el estado local y registra un aviso de entrega por peer en la misma transacción SQLite. Se leen lotes acotados y cada aviso se conserva hasta recibir `DELIVERED_ACK`, incluso tras un reinicio. No se propagan avisos recibidos de otros peers. Mientras un aviso no llega, el otro Gateway puede recibir su propio ACK reenviando la copia. Si llega el aviso primero, `EventBuffer.markDelivered` conserva una marca persistente y `EventBuffer.store` impide que una réplica tardía se vuelva a poner en cola. Una operación TCP ya iniciada al marcar la entrega o al desactivar un enlace puede completar, sin invalidar la idempotencia central.

## Procesamiento y almacenamiento central

`EventProcessor.handleMessage` procesa cada evento cuando llega, no al final de un lote. Las reglas de `AlertRules.evaluate` son independientes: suelo menor a 30 %, temperatura mayor a 35 °C y aire menor a 30 % permiten hasta tres alertas. Los límites son configurables y simulados.

[`database/postgresql/schema.sql`](../database/postgresql/schema.sql) crea `processed_events` y `event_alerts`. La medición guarda un `processing_id` interno, UUID, ejecución, modo, sensor, Gateway de origen y Gateway que la transmitió. `generated_at`, `received_at` y `processed_at` son momentos diferentes: origen, recepción en Java e inserción en PostgreSQL antes del commit. PostgreSQL almacena timestamps con zona, con resolución de microsegundos. `event_alerts.created_at` registra la inserción de cada alerta; no se usa como fin de procesamiento. Las alertas referencian `processing_id`, por lo que dos efectos en `BUFFERED` pueden generar dos grupos de alertas.

En `RESILIENT`, el índice único parcial `resilient_event_identity` se aplica a `(run_id, event_id)` solo en ese modo. `INSERT ... ON CONFLICT (run_id, event_id) WHERE mode = 'RESILIENT' DO NOTHING RETURNING processing_id` decide atómicamente qué trabajador inserta. Si el evento ya se almacenó, no se insertan alertas y se vuelve a responder con ACK. En los otros modos no se usa esa cláusula; la clave interna permite efectos repetidos. Si falla una alerta se revierte toda la transacción. Si falla PostgreSQL se devuelve `ERROR`, no ACK. Se abre una conexión JDBC por operación; la recuperación no requiere reiniciar Java.

```mermaid
sequenceDiagram
    participant G as Gateway
    participant S as Servidor
    participant P as PostgreSQL
    G->>S: EVENT con UUID original
    S->>P: Insertar medición y alertas
    P-->>S: Commit exitoso
    S--xG: Omitir ACK cerrando el socket
    Note over G: El evento sigue pendiente
    G->>S: EVENT con el mismo UUID
    S->>P: INSERT con detección de conflicto
    P-->>S: Conflicto, sin efectos nuevos
    S-->>G: ACK válido
```

La simulación de pérdida se activa con el botón de servidor o con `fault.drop.next.ack=true`. Afecta una sola medición nueva por activación, después del commit. En `BUFFERED`, el reenvío tras ese fallo puede repetir la medición y sus alertas.

## Concurrencia, métricas y garantías

El listener tiene un hilo de aceptación y un grupo acotado de trabajadores con cola limitada; una conexión que supera el límite se cierra. Los timeouts de conexión, lectura y JDBC evitan esperas prolongadas. Cada Gateway programa tareas independientes para simular sensores, entregar al servidor, consultar métricas y atender cada enlace P2P. La generación no realiza llamadas de red. SQLite usa una conexión serializada, WAL y transacciones breves sin red dentro de la sección transaccional. Swing usa el Event Dispatch Thread; muestra snapshots acotados, sin consultas SQL o TCP en ese hilo. Detener recepción cierra el listener y sus sockets; un trabajo cuya transacción ya comenzó puede terminar sin que el ACK alcance al emisor.

- `DIRECT`: como máximo un intento de aplicación; una cola volátil y acotada desacopla generación y TCP. No se crea SQLite para entrega. Si no hay confirmación no se reintenta.
- `BUFFERED`: store-and-forward con entrega al menos una vez, condicionada a conservar la copia y recuperar conectividad. Puede repetir efectos.
- `RESILIENT`: store-and-forward más réplicas e idempotencia. No promete exactamente una transmisión; promete un solo efecto de cada UUID procesado correctamente dentro de la misma ejecución y modo.

Los totales de pendientes, entregados, réplicas y recibos son locales y persistentes; no se suman entre Gateways para obtener UUID únicos. Los intentos, reintentos, originales de la ventana y el máximo de cola muestreado cada 500 ms son del proceso actual. El servidor muestra solicitudes válidas recibidas y duplicados descartados en el proceso, más totales de filas, UUID distintos, efectos repetidos y alertas de PostgreSQL para la ejecución. Los efectos repetidos se calculan como filas menos UUID distintos; las recepciones fallidas no se clasifican como duplicadas. Las tablas centrales muestran hasta 100 mediciones nuevas del proceso actual. La latencia de la interfaz es generación a fin del commit medido en Java para las nuevas mediciones de ese proceso. Desfase de relojes puede sesgarla o volverla negativa; sincronice relojes para pruebas LAN.

El diario `data/journal/` registra solo los originales, también en `DIRECT`, y no habilita recuperación. Para medir pérdidas se cruzan sus UUID con PostgreSQL y con las copias de **todos** los Gateways al terminar la generación y drenar el backlog. Un UUID no observado en PostgreSQL no se declara perdido solo porque quede pendiente o falte inventariar un nodo. Para medir recuperación, tome como inicio el instante en que se habilita el acceso central y como fin el commit del último UUID que estaba pendiente antes de la reconexión; pause la generación y conserve la lista de UUID para medirlo.

El estado persistente permite retomar a nivel de evento; no es un checkpoint distribuido ni un snapshot global. La replicación ocurre en Java: SQLite no comparte datos entre computadoras. No hay consenso o garantía de persistencia si desaparecen todas las copias, no se generan mediciones en un Gateway apagado, y PostgreSQL y el servidor son puntos únicos de fallo del procesamiento. Los controles simulan enlaces o recepción, no todos los efectos de una partición física real. La evaluación en loopback prueba procesos independientes, no una LAN física, y no valida capacidades equivalentes a Mosquitto, Kafka, Flink ni a bases de series temporales.
