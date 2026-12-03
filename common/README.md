# Módulo Common

El módulo `common` contiene los componentes compartidos por los módulos `gateway` y `server` de Smart Agriculture. Su propósito es centralizar los modelos de datos, la lectura de configuraciones y el protocolo de comunicación, evitando duplicar código y manteniendo un formato común para el intercambio de información entre los nodos.

Este módulo funciona como una biblioteca de Java. No se ejecuta de manera independiente.

## Estructura

```text
common/
├── pom.xml
└── src/
    └── main/
        ├── java/
        │   └── smart_agriculture/
        │       └── common/
        │           ├── config/
        │           │   └── Settings.java
        │           ├── model/
        │           │   ├── AgriculturalEvent.java
        │           │   ├── Experiment.java
        │           │   └── ExperimentMode.java
        │           └── network/
        │               ├── Endpoint.java
        │               ├── JsonSerializer.java
        │               ├── Message.java
        │               ├── MessageType.java
        │               ├── TcpExchange.java
        │               └── TcpListener.java
        └── resources/
            └── logback.xml
```

## Componentes

### Configuración (`config`)

La clase `Settings` permite cargar archivos `.properties` y obtener parámetros de texto, enteros, booleanos y direcciones de red. También valida los rangos de los valores numéricos y proporciona valores predeterminados.

Las variables de entorno, cuando están definidas, pueden sobrescribir las propiedades correspondientes. Su uso es opcional, por lo que el sistema puede ejecutarse utilizando únicamente los archivos de configuración.

### Modelos de datos (`model`)

| Clase | Descripción |
| --- | --- |
| `AgriculturalEvent` | Representa una medición de temperatura, humedad ambiental y humedad del suelo. Incluye un UUID, el sensor, el Gateway de origen, el instante de generación y el identificador de ejecución. |
| `Experiment` | Identifica una ejecución mediante su identificador y modo de funcionamiento. |
| `ExperimentMode` | Define los tres modos de funcionamiento del sistema y permite determinar si se utiliza un buffer local. |

Los eventos y las ejecuciones se representan mediante `record`, lo que permite mantener sus atributos inmutables. Sus constructores validan los datos antes de crear las instancias.

Los tres modos de funcionamiento se definen en `ExperimentMode`:

| Característica | DIRECT | BUFFERED | RESILIENT |
| --- | :---: | :---: | :---: |
| Envío directo al servidor | Sí | Sí | Sí |
| Persistencia local y reintentos | No | Sí | Sí |
| Replicación P2P | No | No | Sí |
| Idempotencia en el servidor | No | No | Sí |

La enumeración define los modos; su comportamiento se implementa en los módulos `gateway` y `server`.

### Comunicación (`network`)

| Clase | Descripción |
| --- | --- |
| `Endpoint` | Representa la dirección de un nodo mediante su host y puerto. |
| `JsonSerializer` | Serializa y deserializa objetos Java en formato JSON mediante Jackson. |
| `Message` | Define la estructura de los mensajes y valida que sus datos correspondan a su tipo y ejecución. |
| `MessageType` | Enumera los tipos de mensajes del protocolo. |
| `TcpExchange` | Establece conexiones TCP, envía solicitudes y recibe respuestas. |
| `TcpListener` | Escucha conexiones TCP y delega su procesamiento a un grupo de hilos. |

## Protocolo de comunicación

La comunicación se realiza mediante sockets TCP. Los mensajes se representan en JSON y se transmiten como bytes, utilizando un salto de línea (`\n`) para delimitar cada mensaje. El contenido JSON de cada mensaje tiene un límite de 16 384 bytes (16 KiB).

Cada intercambio establece una conexión TCP, envía una solicitud, espera una respuesta y cierra la conexión. Los tiempos de espera permiten detectar fallos de conexión y de lectura, evitando que una lectura quede bloqueada indefinidamente.

```mermaid
sequenceDiagram
    participant E as Nodo emisor
    participant R as Nodo receptor
    E->>R: Establecer conexión TCP
    E->>R: Solicitud JSON + salto de línea
    R->>R: Validar y procesar mensaje
    alt Existe respuesta
        R-->>E: Respuesta JSON + salto de línea
    else Sin respuesta
        Note over E,R: Se detecta el cierre o el tiempo de espera agotado
    end
    Note over E,R: Cierre de la conexión
```

### Tipos de mensajes

| Tipo | Función |
| --- | --- |
| `EVENT` | Enviar una medición al servidor central. |
| `ACK` | Confirmar el procesamiento de un evento. |
| `REPLICATE` | Enviar una copia de un evento a otro Gateway. |
| `REPLICA_ACK` | Confirmar la recepción y almacenamiento de una réplica. |
| `DELIVERED` | Notificar a otro Gateway que un evento fue entregado al servidor. |
| `DELIVERED_ACK` | Confirmar la recepción del aviso de entrega. |
| `PING` | Comprobar la disponibilidad de un nodo. |
| `PONG` | Responder a una solicitud de disponibilidad. |
| `ERROR` | Comunicar un error. |

Los mensajes `EVENT` y `REPLICATE` contienen el evento completo. Las confirmaciones y avisos asociados a eventos incluyen su UUID sin necesidad de volver a transmitir la medición.

La clase `Message` permite verificar que una confirmación corresponda al tipo de mensaje, nodo emisor, ejecución, modo y UUID esperados. Esta validación ayuda a evitar que se acepte una confirmación correspondiente a un evento diferente.

## Procesamiento concurrente de conexiones

La clase `TcpListener` utiliza un hilo dedicado a aceptar conexiones mediante `ServerSocket` y un `ThreadPoolExecutor` con un número fijo de hilos trabajadores.

Las conexiones se asignan a tareas de procesamiento que pueden esperar en una `ArrayBlockingQueue` cuando los trabajadores están ocupados. La capacidad de la cola es ocho veces el número de trabajadores. Cuando no se pueden aceptar más tareas, la conexión se cierra.

```mermaid
flowchart TD
    A["Conexiones TCP entrantes"] --> B["ServerSocket / Hilo de escucha"]
    B --> C["ThreadPoolExecutor"]
    C -->|"Trabajador disponible"| D["Hilos trabajadores"]
    C -->|"Trabajadores ocupados"| E["ArrayBlockingQueue"]
    E --> D
    C -->|"Cola llena"| F["Cerrar conexión rechazada"]
    D --> G["Leer y procesar mensaje"]
    G --> H["Enviar respuesta si existe y cerrar conexión"]
```

El procesamiento de cada mensaje se delega a una función proporcionada por el nodo que utiliza el receptor. De esta manera, el servidor y los Gateways comparten el mecanismo de comunicación, pero conservan su propia lógica de procesamiento.

Las conexiones abiertas se registran en un conjunto concurrente, lo que permite administrarlas desde distintos hilos y cerrarlas al detener el receptor.

## Tecnologías utilizadas

- **Jackson:** conversión entre objetos Java y JSON, incluyendo tipos temporales como `Instant`.
- **SLF4J y Logback:** generación de registros de ejecución. El archivo `logback.xml` establece el formato de salida en consola, con fechas en UTC y nivel mínimo `INFO`.

## Integración con el sistema

```mermaid
flowchart LR
    G["gateway"] --> C["common"]
    S["server"] --> C
```

Los módulos `gateway` y `server` utilizan `common` como dependencia de Maven. De esta manera, ambos comparten los mismos modelos, validaciones y clases de comunicación.

Al compilar el proyecto completo desde la raíz mediante `mvn clean package`, Maven genera el JAR `common-1.0.0.jar` e incorpora sus clases y recursos a los JAR ejecutables del servidor y los Gateways.

[Volver al README general](../README.md)