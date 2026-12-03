# Módulo Gateway

El módulo `gateway` representa los nodos encargados de generar mediciones agrícolas simuladas, administrar su almacenamiento local y transmitirlas al servidor central. En el modo `RESILIENT`, también permite intercambiar réplicas y avisos de entrega con otros Gateways para recuperar eventos ante fallos de comunicación o la caída de un nodo.

Cada Gateway se ejecuta como un proceso Java independiente y utiliza su propio archivo de configuración.

## Estructura

```text
gateway/
├── pom.xml
└── src/
    └── main/
        └── java/
            └── smart_agriculture/
                └── gateway/
                    ├── GatewayApplication.java
                    ├── config/
                    │   └── GatewayConfiguration.java
                    ├── persistence/
                    │   ├── EventBuffer.java
                    │   └── GenerationJournal.java
                    ├── service/
                    │   ├── ActivityLog.java
                    │   ├── GatewayService.java
                    │   └── PeerReplicationService.java
                    ├── simulation/
                    │   └── SensorSimulator.java
                    └── view/
                        └── GatewayWindow.java
```

## Componentes

| Clase | Responsabilidad |
| --- | --- |
| `GatewayApplication` | Punto de entrada. Carga la configuración, inicia el servicio y, cuando corresponde, abre la interfaz gráfica. |
| `GatewayConfiguration` | Lee y valida los parámetros de red, los peers, la persistencia y la simulación de sensores. |
| `EventBuffer` | Administra los eventos, intentos, réplicas y avisos de entrega persistidos en SQLite. |
| `GenerationJournal` | Registra en CSV los identificadores de los eventos originales generados. |
| `ActivityLog` | Registra mensajes en consola y conserva los últimos 100 mensajes de actividad en memoria. |
| `GatewayService` | Coordina las tareas de generación, almacenamiento, entrega, replicación y actualización de estadísticas. |
| `PeerReplicationService` | Administra la comunicación P2P, el estado de los peers y el intercambio de réplicas y avisos. |
| `SensorSimulator` | Genera mediciones agrícolas mediante sensores virtuales. |
| `GatewayWindow` | Proporciona la interfaz gráfica de supervisión y control. |

```mermaid
flowchart TD
    A["GatewayApplication"] --> C["GatewayConfiguration"]
    A --> S["GatewayService"]
    A --> V["GatewayWindow"]
    V -->|"Controles y consulta de estado"| S
    S --> M["SensorSimulator"]
    S --> J["GenerationJournal"]
    S --> B["EventBuffer"]
    S --> T["TcpExchange"]
    S --> P["PeerReplicationService"]
    S --> L["ActivityLog"]
    B --> DB[("SQLite local")]
    J --> CSV["Diario CSV"]
    T --> R["Servidor central"]
    P --> O["Otros Gateways"]
    P --> B
```

## Configuración y topología

Los archivos `config/gateway-a.properties`, `config/gateway-b.properties` y `config/gateway-c.properties` se encuentran en la raíz del proyecto. Permiten ejecutar distintas instancias utilizando el mismo JAR, sin modificar el código fuente.

| Gateway | Dirección de escucha P2P | Base de datos local | Peers configurados |
| --- | --- | --- | --- |
| A | `127.0.0.1:5001` | `data/gateway-a.db` | B y C |
| B | `127.0.0.1:5002` | `data/gateway-b.db` | A y C |
| C | `127.0.0.1:5003` | `data/gateway-c.db` | A y B |

Los tres Gateways tienen como destino el servidor central en `127.0.0.1:6000`. En modo `RESILIENT`, la topología establece una malla P2P sin coordinador entre los Gateways. Los peers se definen mediante propiedades `peer.<ID>.host` y `peer.<ID>.port`; no se descubren automáticamente.

```mermaid
flowchart LR
    A["Gateway A"] <--> B["Gateway B"]
    B <--> C["Gateway C"]
    C <--> A
    A --> S["Servidor central"]
    B --> S
    C --> S
```

Cada Gateway admite hasta 32 peers. El modo y el identificador de ejecución deben coincidir con los del servidor y los peers con los que se comunica. Para utilizar varios equipos en una red local, se deben ajustar las direcciones de escucha y de destino, además de permitir los puertos TCP correspondientes.

## Simulación de sensores

La clase `SensorSimulator` crea sensores virtuales con identificadores como `A-1`, `A-2` y `B-1`. Cada sensor utiliza un generador `SplittableRandom` derivado de una semilla configurable y del identificador del Gateway, con una secuencia pseudoaleatoria propia.

De manera predeterminada, se simulan cinco sensores por Gateway y se programa un ciclo de generación con un retraso de 2000 ms entre ciclos. Cada ciclo intenta generar un evento por sensor.

| Medición | Rango simulado |
| --- | --- |
| Temperatura | 15 a menos de 40 °C |
| Humedad ambiental | 20 a menos de 90 % |
| Humedad del suelo | 10 a menos de 80 % |

Cada medición se representa mediante un `AgriculturalEvent` con un UUID, el identificador del sensor y Gateway de origen, sus valores, el instante de generación y la ejecución correspondiente.

Fragmento de `SensorSimulator.java`:

```java
var event = new AgriculturalEvent(UUID.randomUUID(), sensor.sensorId(), configuration.gatewayId(),
        sensor.random().nextDouble(15, 40), sensor.random().nextDouble(20, 90),
        sensor.random().nextDouble(10, 80), Instant.now(), configuration.experiment().runId());
if (!acceptMeasurement.test(event)) {
    return;
}
```

El UUID identifica cada evento durante sus reintentos y replicaciones. Si el servicio no puede aceptar una medición, se detiene el ciclo de generación; `GatewayService` conserva temporalmente el evento y vuelve a intentar completar su almacenamiento en el siguiente ciclo antes de generar otros.

## Modos de funcionamiento

| Característica | DIRECT | BUFFERED | RESILIENT |
| --- | :---: | :---: | :---: |
| Cola temporal de mediciones en memoria | Sí | No | No |
| Persistencia de mediciones en SQLite | No | Sí | Sí |
| Reintentos de entrega | No | Sí | Sí |
| Replicación P2P | No | No | Sí |
| Avisos de entrega entre pares | No | No | Sí |
| Registro de identificadores en CSV | Sí | Sí | Sí |
| Idempotencia en el servidor | No | No | Sí |

### DIRECT

Los eventos se colocan en una cola temporal `ArrayBlockingQueue` con capacidad de 512 elementos. La tarea de entrega retira hasta 64 eventos por ciclo y realiza, como máximo, un intento de envío por evento.

Si la comunicación está deshabilitada, la cola está llena o no se recibe una confirmación válida, el evento no se reintenta. El diario CSV conserva sus identificadores, pero no permite reconstruir la medición completa.

### BUFFERED

Las mediciones se almacenan en SQLite antes de su envío al servidor. La tarea de entrega consulta hasta 64 eventos pendientes, registra cada intento y envía los eventos mediante TCP.

Cuando se recibe un ACK válido, el evento se marca como entregado. Si la comunicación falla, los eventos permanecen pendientes y se pueden recuperar en ciclos posteriores o después de reiniciar el Gateway con la misma ejecución, modo y base de datos.

### RESILIENT

Conserva el funcionamiento de `BUFFERED` y añade replicación P2P. Los Gateways intercambian copias de sus eventos originales que todavía están pendientes y notifican a los peers cuando una entrega se confirma.

Cada Gateway puede enviar al servidor tanto sus eventos propios como las réplicas recibidas. Por ello, un evento puede recuperarse aunque su Gateway de origen deje de funcionar, siempre que exista una copia persistente accesible. La idempotencia del servidor evita almacenar dos veces el mismo evento en este modo.

## Persistencia local

La clase `EventBuffer` utiliza JDBC para administrar una base de datos SQLite independiente por Gateway. Cuando se utiliza un modo con buffer, las tablas se inicializan automáticamente al iniciar el servicio, a partir del esquema SQLite incorporado como recurso del JAR. No es necesario crearlas manualmente.

| Tabla | Propósito |
| --- | --- |
| `buffered_events` | Almacena mediciones propias y réplicas, sus intentos de entrega y su estado. |
| `delivery_marks` | Conserva las marcas de entrega, incluso cuando todavía no se ha recibido el evento correspondiente. |
| `replica_receipts` | Registra qué peers confirmaron el almacenamiento de una réplica. |
| `delivery_notices` | Mantiene los avisos de entrega pendientes de confirmación por cada peer. |

Las operaciones se restringen al identificador de ejecución y modo actuales. Las claves primarias compuestas y las instrucciones `ON CONFLICT DO NOTHING` evitan insertar duplicados en las tablas correspondientes.

Se utiliza el modo WAL (Write-Ahead Logging) de SQLite y un tiempo de espera de 3000 ms ante bloqueos de la base de datos. Los métodos que acceden a la conexión compartida se sincronizan para serializar el acceso desde los distintos hilos.

El registro de una entrega y la creación de sus avisos pendientes se realizan en la misma transacción. Si ocurre un error, se revierten las modificaciones mediante `rollback()`. Esto permite conservar los avisos pendientes después de reiniciar el Gateway.

### Diario de generación

La clase `GenerationJournal` registra el identificador de ejecución, Gateway de origen, UUID, sensor e instante de generación de cada evento original. Los archivos se guardan en `data/journal/`, con nombres como `A_RESILIENT_demo-001.csv`.

El diario permite consultar qué eventos se generaron originalmente. No contiene los valores completos de las mediciones ni sustituye al buffer de SQLite.

## Entrega y recuperación de eventos

```mermaid
flowchart TD
    A["Generar medición"] --> J["Registrar identificadores en CSV"]
    J --> B{"Modo de funcionamiento"}
    B -->|"DIRECT"| Q["Cola temporal en memoria"]
    B -->|"BUFFERED o RESILIENT"| DB[("SQLite: eventos pendientes")]
    Q --> E["Intentar envío TCP al servidor"]
    DB --> E
    E --> F{"ACK válido"}
    F -->|"Sí"| G["Registrar entrega"]
    F -->|"No, DIRECT"| H["Sin confirmación: no se reintenta"]
    F -->|"No, con buffer"| DB
    G --> I{"Modo RESILIENT"}
    I -->|"Sí"| N["Avisos de entrega a peers"]
    I -->|"No"| Z["Finalizar"]
```

El método `sendEvent()` de `GatewayService` envía un mensaje `EVENT` y verifica que la respuesta sea un ACK del servidor esperado, correspondiente al mismo modo, ejecución y UUID.

```java
var request = Message.withEvent(MessageType.EVENT, configuration.gatewayId(), configuration.experiment(), event);
Message response = configuration.exchange().sendMessage(configuration.server(), request);
if (!response.confirms(MessageType.ACK, configuration.serverId(), configuration.experiment(), event.eventId())) {
    changeServerStatus("Sin ACK válido");
    activity.record("Entrega de %s sin confirmar: respuesta %s".formatted(event.eventId(), response.type()));
    return false;
}
```

El envío por TCP no garantiza por sí solo que una medición se haya almacenado definitivamente. La confirmación de aplicación y los reintentos permiten recuperar entregas no confirmadas, aunque también pueden producir reenvíos.

## Replicación P2P

La clase `PeerReplicationService` programa una tarea periódica independiente para cada peer. En cada ciclo:

1. Envía un mensaje `PING` y verifica la respuesta `PONG`.
2. Envía hasta 32 avisos de entrega pendientes y espera las confirmaciones `DELIVERED_ACK`.
3. Envía hasta 32 réplicas pendientes mediante `REPLICATE` y registra sus confirmaciones `REPLICA_ACK`.

Únicamente el Gateway de origen puede enviar réplicas de sus eventos. Los receptores validan que los mensajes procedan de un peer configurado y correspondan a la misma ejecución y modo.

### Ejemplo de recuperación ante la caída de un Gateway

```mermaid
sequenceDiagram
    participant A as Gateway A
    participant B as Gateway B
    participant S as Servidor central
    A->>A: Almacenar evento en SQLite
    A->>B: REPLICATE (evento original)
    B->>B: Almacenar copia en SQLite
    B-->>A: REPLICA_ACK
    Note over A: Gateway de origen fuera de servicio
    B->>S: EVENT (réplica con el mismo UUID)
    S->>S: Procesar y almacenar evento
    S-->>B: ACK
    B->>B: Registrar entrega y avisos pendientes
    Note over A: Gateway A vuelve a estar disponible
    B->>A: DELIVERED (UUID)
    A->>A: Registrar entrega
    A-->>B: DELIVERED_ACK
```

Los avisos de entrega reducen reenvíos innecesarios. Si dos Gateways envían el mismo evento antes de sincronizar sus marcas, la idempotencia del servidor en modo `RESILIENT` evita almacenar el duplicado.

La replicación es asíncrona: no garantiza que todos los eventos tengan una copia antes de que falle su Gateway de origen. Tampoco sustituye al servidor central ni a PostgreSQL.

## Programación concurrente

`GatewayService` utiliza un `ScheduledExecutorService` para ejecutar tareas periódicas de manera concurrente. El número de hilos del ejecutor depende de la cantidad de peers y del modo de funcionamiento.

```java
scheduler = Executors.newScheduledThreadPool(
        3 + (replication == null ? 0 : configuration.peers().size()));
```

| Tarea | Retraso predeterminado entre ejecuciones |
| --- | --- |
| Generación de mediciones | 2000 ms |
| Entrega y reintentos | 1000 ms |
| Actualización de estadísticas | 500 ms |
| Intercambio P2P por peer | 1000 ms (solo en RESILIENT) |

Las tareas se programan con `scheduleWithFixedDelay()`, que espera el intervalo configurado desde el final de una ejecución hasta el inicio de la siguiente. Esto evita la superposición de una tarea periódica consigo misma.

En modo `RESILIENT`, el Gateway también inicia un `TcpListener` con cuatro trabajadores para recibir mensajes P2P. Este receptor utiliza un hilo de escucha y una cola de procesamiento limitada, independiente del ejecutor de tareas periódicas.

Otros mecanismos empleados son:

- `ArrayBlockingQueue`: comunicación entre las tareas de generación y entrega en modo DIRECT.
- `AtomicLong` y `AtomicBoolean`: contadores y control de cierre mediante operaciones atómicas.
- `volatile`: visibilidad del estado de comunicación, generación y estadísticas entre hilos.
- `synchronized`: protección del acceso a SQLite, el diario y los historiales compartidos.

## Interfaz gráfica

La clase `GatewayWindow` utiliza Swing con FlatLaf oscuro y permite supervisar el funcionamiento del nodo. La interfaz se crea en el hilo de eventos de Swing y se actualiza cada 500 ms mediante un `Timer`, consultando el estado publicado por el servicio.

La ventana presenta:

- Identificador, dirección, modo de funcionamiento y ejecución.
- Estadísticas de generación, entregas, eventos pendientes, réplicas e intentos.
- Tabla de eventos recientes con sus mediciones, UUID y Gateway de origen.
- Estado y último contacto de los peers.
- Registro de actividad reciente.

Los botones permiten iniciar o detener la generación y simular desconexiones con el servidor. En modo `RESILIENT`, también permiten deshabilitar o restablecer la comunicación P2P. Estas acciones simulan fallos en la comunicación del nodo; no detienen físicamente los demás procesos.

## Compilación y ejecución

Desde la raíz del proyecto, se compilan todos los módulos mediante Maven:

```bash
mvn clean package
```

Con el servidor central iniciado y configurado, se ejecuta cada Gateway en una terminal independiente:

```bash
java -jar gateway/target/gateway-1.0.0-app.jar config/gateway-a.properties
```

```bash
java -jar gateway/target/gateway-1.0.0-app.jar config/gateway-b.properties
```

```bash
java -jar gateway/target/gateway-1.0.0-app.jar config/gateway-c.properties
```

La opción `--headless` se puede añadir después de la ruta de configuración para ejecutar un Gateway sin interfaz gráfica. Los procesos se pueden detener mediante `Ctrl + C` en sus respectivas terminales. Al finalizar, se solicita el cierre de las tareas, las conexiones TCP y los recursos de almacenamiento.

## Tecnologías utilizadas

- **Common:** modelos, configuración, protocolo TCP y serialización JSON compartidos.
- **SQLite y JDBC:** persistencia local de los eventos y estados de entrega.
- **Swing y FlatLaf:** interfaz gráfica de supervisión.
- **SLF4J y Logback:** registro de actividad en consola.

[Consultar el módulo common](../common/README.md)
[Volver al README general](../README.md)