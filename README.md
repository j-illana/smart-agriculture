# Smart Agriculture

**Programación Distribuida y Aplicada · Ingeniería en Ciencias de la Computación · BUAP**

Sistema distribuido tolerante a fallos para el procesamiento de eventos en agricultura inteligente

## Descripción

Smart Agriculture es una app que simula la generación y el procesamiento de mediciones agrícolas mediante un sistema distribuido. Los sensores virtuales generan datos de temperatura, humedad ambiental y humedad del suelo. Los Gateways envían las mediciones a un servidor central, que las procesa y almacena en PostgreSQL, además de generar alertas a partir de umbrales configurables.

El sistema permite comparar distintos mecanismos de entrega ante fallos de comunicación. En su modo más completo, los Gateways conservan mediciones en SQLite, replican eventos a otros nodos mediante una red P2P y reintentan las entregas pendientes. El servidor evita efectos duplicados mediante idempotencia.

El proyecto adapta la propuesta de procesamiento distribuido de eventos en agricultura inteligente a una implementación académica basada en Java y sockets TCP.

## Arquitectura

El proyecto se organiza como un proyecto Maven multimódulo con tres componentes:

| Módulo | Responsabilidad |
| --- | --- |
| [common](common/README.md) | Modelos de datos, lectura de configuración, serialización JSON y protocolo TCP compartido. |
| [gateway](gateway/README.md) | Simulación de sensores, almacenamiento local, entrega, reintentos y replicación P2P. |
| [server](server/README.md) | Recepción concurrente, procesamiento, generación de alertas y persistencia en PostgreSQL. |

El módulo `common` es una biblioteca compartida. El servidor y cada Gateway se ejecutan como procesos Java independientes. En la configuración predeterminada se utilizan tres Gateways y un servidor central, cada uno con su propia ventana de supervisión.

```mermaid
flowchart TB
    subgraph G["Nodos Gateway"]
        A["Gateway A<br/>Puerto 5001"]
        B["Gateway B<br/>Puerto 5002"]
        C["Gateway C<br/>Puerto 5003"]
        A <-->|"P2P"| B
        B <-->|"P2P"| C
        C <-->|"P2P"| A
        A --- DA[("SQLite A")]
        B --- DB[("SQLite B")]
        C --- DC[("SQLite C")]
    end
    A -->|"Eventos TCP/JSON"| S["Servidor central<br/>Puerto 6000"]
    B -->|"Eventos TCP/JSON"| S
    C -->|"Eventos TCP/JSON"| S
    S --> P[("PostgreSQL<br/>smart_agriculture")]
```

El diagrama representa el modo `RESILIENT`. Los enlaces P2P se utilizan para intercambiar réplicas y avisos de entrega, no para sustituir el procesamiento central.

## Modos de funcionamiento

| Característica | DIRECT | BUFFERED | RESILIENT |
| --- | :---: | :---: | :---: |
| Envío de eventos al servidor | Sí | Sí | Sí |
| Persistencia de mediciones en SQLite | No | Sí | Sí |
| Reintentos de entrega | No | Sí | Sí |
| Replicación P2P | No | No | Sí |
| Idempotencia central | No | No | Sí |
| Diario CSV de eventos generados | Sí | Sí | Sí |

- **DIRECT:** utiliza una cola temporal en memoria y realiza como máximo un intento de entrega por evento. Los eventos sin confirmación no se reintentan.
- **BUFFERED:** conserva las mediciones en SQLite y reintenta los envíos pendientes cuando el servidor vuelve a estar disponible.
- **RESILIENT:** añade replicación P2P, avisos de entrega e idempotencia central. Un Gateway puede entregar una réplica de un evento generado por otro.

El modo y el identificador de ejecución se configuran en los archivos `.properties`. Todos los nodos que se comuniquen deben utilizar los mismos valores.

## Flujo de procesamiento

```mermaid
flowchart LR
    A["Sensor virtual"] --> B["Gateway"]
    B -->|"EVENT"| S["Servidor"]
    S --> R["Evaluación de alertas"]
    R --> D[("PostgreSQL")]
    D -->|"Commit"| S
    S -->|"ACK"| B
```

Cada medición se identifica mediante un UUID que se conserva durante los reintentos y replicaciones. Los mensajes se transmiten utilizando JSON delimitado por saltos de línea sobre TCP. El ACK de aplicación permite confirmar el resultado del almacenamiento, mientras que la idempotencia en modo RESILIENT impide repetir los efectos persistidos.

## Tecnologías

| Tecnología | Uso |
| --- | --- |
| Java 22 | Implementación de la aplicación y programación concurrente. |
| Apache Maven | Construcción multimódulo, dependencias y empaquetado de JAR. |
| Sockets TCP | Comunicación entre los nodos del sistema. |
| Jackson | Serialización y deserialización de mensajes JSON. |
| SQLite y JDBC | Almacenamiento local en los Gateways. |
| PostgreSQL y JDBC | Persistencia central de mediciones y alertas. |
| Swing y FlatLaf | Interfaces gráficas de supervisión y control. |
| SLF4J y Logback | Registro de actividad en consola. |

## Estructura del proyecto

```text
smart-agriculture/
├── common/
├── gateway/
├── server/
├── config/
│   ├── gateway-a.properties
│   ├── gateway-b.properties
│   ├── gateway-c.properties
│   └── server.properties
├── database/
│   ├── postgresql/
│   │   ├── init.sql
│   │   └── schema.sql
│   └── sqlite/
├── .gitignore
├── pom.xml
├── README.md
└── INSTALACION.md
```

Los módulos contienen su propio `pom.xml`, código fuente y documentación. Los directorios `target/` y `data/` se generan durante la compilación y la ejecución, respectivamente. El archivo `config/server.local.properties` se crea localmente y no se incluye en el repositorio.

## Instalación y ejecución

Se requiere JDK 22, Maven y PostgreSQL. Para una instalación completa, debe consultarse [INSTALACION.md](INSTALACION.md), donde se describe la creación manual del rol y la base de datos mediante un cliente gráfico, la ejecución del esquema y la configuración de las credenciales locales.

Una vez configurada la base de datos, el proyecto se compila desde su directorio raíz:

```bash
mvn clean package
```

Se inicia el servidor en una terminal:

```bash
java -jar server/target/server-1.0.0-app.jar config/server.local.properties
```

Posteriormente, se inicia cada Gateway en una terminal independiente:

```bash
java -jar gateway/target/gateway-1.0.0-app.jar config/gateway-a.properties
java -jar gateway/target/gateway-1.0.0-app.jar config/gateway-b.properties
java -jar gateway/target/gateway-1.0.0-app.jar config/gateway-c.properties
```

Cada línea corresponde a un proceso diferente. Para detenerlos se utiliza `Ctrl + C` en sus respectivas terminales.

La aplicación incluye una interfaz gráfica para cada nodo. Los Gateways permiten iniciar y detener la generación de sensores, simular desconexiones con el servidor y, en modo RESILIENT, controlar la comunicación P2P.

El servidor permite consultar mediciones, alertas y estadísticas, detener o restablecer la recepción TCP y omitir intencionalmente un ACK después de almacenar una nueva medición.

## Documentación

- [Módulo common](common/README.md)
- [Módulo gateway](gateway/README.md)
- [Módulo server](server/README.md)
- [Guía de instalación](INSTALACION.md)