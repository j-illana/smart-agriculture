# Módulo Server

El módulo `server` representa el servidor central de Smart Agriculture. Su función es recibir las mediciones agrícolas enviadas por los Gateways, procesarlas de forma concurrente, evaluar las reglas de alerta y almacenar los resultados en PostgreSQL. Una vez confirmada la transacción, responde al nodo emisor mediante un mensaje de confirmación (ACK).

En el modo `RESILIENT`, el servidor aplica un mecanismo de idempotencia para impedir que los reenvíos y las entregas de réplicas produzcan registros duplicados o nuevas alertas para un evento previamente almacenado.

## Estructura

```text
server/
├── pom.xml
└── src/
    └── main/
        └── java/
            └── smart_agriculture/
                └── server/
                    ├── ServerApplication.java
                    ├── config/
                    │   └── ServerConfiguration.java
                    ├── persistence/
                    │   └── PostgresEventRepository.java
                    ├── processing/
                    │   ├── AlertRules.java
                    │   ├── AlertType.java
                    │   └── EventProcessor.java
                    ├── service/
                    │   └── ServerService.java
                    └── view/
                        └── ServerWindow.java
```

## Componentes

| Clase | Responsabilidad |
| --- | --- |
| `ServerApplication` | Carga la configuración, inicia el servicio y abre la interfaz gráfica cuando corresponde. |
| `ServerConfiguration` | Define y valida los parámetros del servidor, sus trabajadores, los umbrales de alerta y la simulación de fallos. |
| `PostgresEventRepository` | Administra las conexiones, transacciones, inserciones y consultas de estadísticas en PostgreSQL. |
| `AlertRules` | Evalúa las mediciones para determinar las alertas que corresponden a cada evento. |
| `AlertType` | Define los tipos de alertas y sus descripciones. |
| `EventProcessor` | Valida los mensajes, procesa los eventos y administra las confirmaciones y estadísticas de recepción. |
| `ServerService` | Coordina el receptor TCP y las tareas de supervisión de la base de datos. |
| `ServerWindow` | Muestra las mediciones, alertas, estadísticas y controles de simulación de fallos. |

```mermaid
flowchart TD
    A["ServerApplication"] --> C["ServerConfiguration"]
    A --> S["ServerService"]
    A --> V["ServerWindow"]
    V -->|"Controles y estado"| S
    S --> T["TcpListener (common)"]
    T -->|"handleMessage"| P["EventProcessor"]
    P --> R["AlertRules"]
    P --> D["PostgresEventRepository"]
    S -->|"Consulta de estadísticas"| D
    D --> DB[("PostgreSQL")]
```

## Configuración

El servidor utiliza el archivo `config/server.local.properties`, creado a partir de `config/server.properties` con la contraseña de PostgreSQL añadida.

| Propiedad | Valor predeterminado |
| --- | --- |
| `server.id` | `central` |
| `server.bind.host` | `127.0.0.1` |
| `server.port` | `6000` |
| `server.workers` | `8` |
| `read.timeout.ms` | `2000` |
| `postgres.host` | `127.0.0.1` |
| `postgres.port` | `5432` |
| `postgres.database` | `smart_agriculture` |
| `postgres.user` | `smart_agriculture` |
| `experiment.mode` | `RESILIENT` |
| `experiment.run.id` | `demo-001` |
| `fault.drop.next.ack` | `false` |

La contraseña se establece mediante `postgres.password` en el archivo local, que no se versiona. Las variables de entorno de PostgreSQL y del experimento, si están definidas, tienen prioridad sobre sus propiedades equivalentes; no es necesario utilizarlas para el arranque normal.

El modo y el identificador de ejecución deben coincidir con los de los Gateways. El proceso de creación de la base de datos se explica en la [guía de instalación](../INSTALACION.md).

## Recepción y procesamiento de eventos

El servicio utiliza la clase `TcpListener` del módulo `common` para recibir solicitudes TCP. Los mensajes se deserializan desde JSON y su procesamiento se delega a `EventProcessor.handleMessage()`.

El servidor admite dos tipos de solicitudes:

| Mensaje | Comportamiento |
| --- | --- |
| `PING` | Devuelve `PONG` para comprobar la disponibilidad del servidor mediante TCP. |
| `EVENT` | Recibe una medición, evalúa sus alertas e intenta almacenarla en PostgreSQL. |

Los mensajes de otras ejecuciones, otros modos o tipos no admitidos reciben una respuesta `ERROR`. Una respuesta PONG demuestra que el receptor TCP puede responder, pero no garantiza que PostgreSQL esté disponible.

```mermaid
flowchart TD
    A["Recibir mensaje TCP"] --> B{"¿Coinciden modo y ejecución?"}
    B -->|"No"| E["Responder ERROR"]
    B -->|"Sí"| C{"Tipo de mensaje"}
    C -->|"PING"| F["Responder PONG"]
    C -->|"Otro"| E
    C -->|"EVENT"| G["Evaluar reglas de alerta"]
    G --> H["Almacenar evento y alertas"]
    H --> I{"¿Transacción exitosa?"}
    I -->|"No"| E
    I -->|"Sí"| J{"¿Nueva inserción?"}
    J -->|"No"| K["Reconocer duplicado"]
    K --> M["Responder ACK"]
    J -->|"Sí"| L["Actualizar estadísticas"]
    L --> N{"¿Omisión de ACK activada?"}
    N -->|"No"| M
    N -->|"Sí"| O["Cerrar intercambio sin ACK"]
```

El identificador del Gateway de origen se conserva en el evento, mientras que el identificador del emisor pertenece al mensaje. Esta distinción permite identificar una medición entregada por un Gateway distinto del que la generó.

## Generación de alertas

La clase `AlertRules` compara los valores de cada evento con los umbrales de configuración.

| Tipo de alerta | Condición predeterminada |
| --- | --- |
| `LOW_SOIL_HUMIDITY` | Humedad del suelo inferior a 30 %. |
| `HIGH_TEMPERATURE` | Temperatura superior a 35 °C. |
| `LOW_AIR_HUMIDITY` | Humedad ambiental inferior a 30 %. |

Las condiciones son independientes, por lo que un evento puede generar ninguna, una o varias alertas. Los valores iguales a los umbrales no activan las reglas correspondientes.

Fragmento de `AlertRules.java`:

```java
if (event.soilHumidity() < minimumSoilHumidity) {
    alerts.add(AlertType.LOW_SOIL_HUMIDITY);
}
if (event.temperature() > maximumTemperature) {
    alerts.add(AlertType.HIGH_TEMPERATURE);
}
if (event.airHumidity() < minimumAirHumidity) {
    alerts.add(AlertType.LOW_AIR_HUMIDITY);
}
```

Los umbrales son configurables y tienen fines demostrativos. No representan recomendaciones agronómicas.

## Persistencia en PostgreSQL

La clase `PostgresEventRepository` utiliza JDBC y `PGSimpleDataSource` para establecer conexiones con PostgreSQL. Cada operación de almacenamiento obtiene y cierra su propia conexión, lo que permite que los trabajadores procesen eventos concurrentemente sin compartir una misma conexión JDBC.

El esquema relacional se define en `database/postgresql/schema.sql`.

| Tabla | Propósito |
| --- | --- |
| `processed_events` | Almacena las mediciones, UUID, ejecución, modo, sensor, Gateway de origen, emisor e instantes de generación, recepción y procesamiento. |
| `event_alerts` | Almacena las alertas asociadas a una medición procesada mediante `processing_id`. |

```mermaid
erDiagram
    PROCESSED_EVENTS ||--o{ EVENT_ALERTS : genera
    PROCESSED_EVENTS {
        bigint processing_id PK
        text run_id
        text mode
        uuid event_id
        text sensor_id
        text origin_gateway_id
        text sender_gateway_id
        double temperature
        double air_humidity
        double soil_humidity
        timestamptz generated_at
        timestamptz received_at
        timestamptz processed_at
    }
    EVENT_ALERTS {
        bigint processing_id PK, FK
        text alert_type PK
        timestamptz created_at
    }
```

Una medición y sus alertas se almacenan dentro de una misma transacción:

1. Se deshabilita la confirmación automática de operaciones.
2. Se inserta la medición y se obtiene su `processing_id`.
3. Si se insertó una medición nueva, se almacenan las alertas correspondientes.
4. Se confirma la transacción mediante `commit()`.
5. Si ocurre un error SQL, se intenta revertir la transacción mediante `rollback()` y no se devuelve un ACK de éxito.

Se utilizan consultas parametrizadas mediante `PreparedStatement`, tiempos de espera y operaciones por lotes para insertar las alertas.

## Idempotencia y tolerancia a fallos

En el modo `RESILIENT`, PostgreSQL impide insertar más de una vez el mismo UUID dentro de una ejecución. Para ello, el esquema utiliza un índice único parcial:

```sql
CREATE UNIQUE INDEX IF NOT EXISTS resilient_event_identity
    ON processed_events (run_id, event_id)
    WHERE mode = 'RESILIENT';
```

El repositorio añade la siguiente cláusula a la inserción únicamente en este modo:

```java
String conflictClause = mode == ExperimentMode.RESILIENT
        ? "ON CONFLICT (run_id, event_id) WHERE mode = 'RESILIENT' DO NOTHING " : "";
```

Cuando se reconoce un duplicado, la inserción no crea un nuevo registro ni devuelve un nuevo `processing_id`. Por tanto, tampoco se almacenan nuevamente las alertas. El servidor incrementa su contador de duplicados descartados y responde con un ACK que indica que el evento ya fue almacenado.

Este mecanismo se aplica en la base de datos, incluso si varios trabajadores intentan insertar simultáneamente el mismo UUID. En los modos `DIRECT` y `BUFFERED` no se aplica el índice parcial, por lo que el esquema permite efectos duplicados.

### Simulación de pérdida de un ACK

El servidor permite omitir intencionalmente la siguiente confirmación correspondiente a una nueva medición almacenada. Esta omisión ocurre después del `commit`, no antes. Para activarla se utiliza el botón **Omitir próximo ACK** o la propiedad `fault.drop.next.ack=true` al arrancar.

```mermaid
sequenceDiagram
    participant G as Gateway
    participant S as Servidor
    participant DB as PostgreSQL
    G->>S: EVENT (UUID X)
    S->>DB: Insertar evento y alertas
    DB-->>S: Commit confirmado
    Note over S,G: Se omite el ACK intencionalmente
    G->>G: Mantener el evento pendiente
    G->>S: EVENT (reintento del UUID X)
    S->>DB: Intentar insertar el mismo UUID
    DB-->>S: Duplicado, sin nueva inserción
    S-->>G: ACK (Ya almacenado)
    G->>G: Registrar entrega
```

El diagrama corresponde al modo `RESILIENT`. La combinación de reintentos del Gateway e idempotencia del servidor evita repetir los efectos persistidos, aunque el mismo evento pueda recibirse varias veces.

Un `AtomicBoolean` y su operación `compareAndSet(true, false)` garantizan que una activación del indicador sea consumida por un solo trabajador.

## Programación concurrente

La recepción se apoya en el modelo de concurrencia implementado en `common`:

- Un hilo acepta conexiones mediante `ServerSocket`.
- Un `ThreadPoolExecutor` administra los trabajadores que procesan las solicitudes.
- Una `ArrayBlockingQueue` limita la cantidad de tareas pendientes.

Con la configuración de ocho trabajadores, se pueden procesar hasta ocho conexiones simultáneamente y mantener hasta 64 tareas en la cola del ejecutor. Si la capacidad se agota o el ejecutor no admite más tareas, se cierra la conexión rechazada.

Además, `ServerService` utiliza un `ScheduledExecutorService` de dos hilos para la supervisión:

| Tarea | Retraso entre ejecuciones |
| --- | --- |
| Aplicación del control de recepción TCP | 200 ms |
| Consulta de disponibilidad y estadísticas de PostgreSQL | 1500 ms |

Los contadores de recepción, duplicados y ACK omitidos utilizan `AtomicLong`. El historial y el cálculo de latencia se protegen mediante métodos `synchronized`, mientras que los estados del servicio se publican mediante variables `volatile`.

## Interfaz gráfica y métricas

La ventana del servidor se implementa con Swing y FlatLaf. Se ejecuta en el hilo de eventos de Swing y se actualiza cada 500 ms mediante un `Timer).

La interfaz muestra la disponibilidad de la recepción TCP y PostgreSQL, una tabla con los últimos 100 eventos nuevos almacenados durante el proceso actual y las alertas asociadas a esos eventos.

| Métrica | Significado |
| --- | --- |
| Procesados | Total de filas almacenadas para la ejecución y modo, consultado desde PostgreSQL. |
| Únicos | Número de UUID diferentes almacenados. |
| Efectos duplicados | Diferencia entre filas procesadas y UUID únicos. |
| Alertas | Cantidad de alertas almacenadas. |
| Recibidos | Mensajes EVENT válidos para la ejecución y modo recibidos desde el inicio del proceso. |
| Duplicados descartados | Inserciones duplicadas evitadas por la idempotencia. |
| ACK omitidos | Confirmaciones omitidas intencionalmente. |
| Latencia media | Tiempo promedio desde la generación del evento hasta completar su procesamiento en el servidor, para las nuevas inserciones del proceso actual. |

Los totales consultados en PostgreSQL se conservan entre reinicios. Los contadores de ejecución y el historial de la interfaz se reinician cuando comienza un nuevo proceso. La comparación de marcas temporales entre equipos requiere relojes sincronizados para interpretar correctamente la latencia.

Los controles permiten detener y restablecer la recepción sin cerrar la aplicación, así como activar la omisión de un ACK. La detención de la recepción no detiene el servicio PostgreSQL.

## Compilación y ejecución

Desde la raíz del proyecto:

```bash
mvn clean package
```

Con PostgreSQL iniciado y el esquema creado:

```bash
java -jar server/target/server-1.0.0-app.jar config/server.local.properties
```

La opción `--headless` permite ejecutar el servidor sin interfaz gráfica:

```bash
java -jar server/target/server-1.0.0-app.jar config/server.local.properties --headless
```

El proceso se puede detener mediante `Ctrl + C`. El hook de cierre solicita la detención de las tareas periódicas y la liberación de los recursos TCP.

## Tecnologías utilizadas

- Módulo compartido `common`.
- PostgreSQL y JDBC.
- Swing y FlatLaf.
- SLF4J y Logback.

[Consultar el módulo common](../common/README.md)
[Volver al README general](../README.md)