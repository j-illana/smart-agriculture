# Guía de instalación y ejecución

Esta guía describe la configuración de Smart Agriculture desde cero en una computadora local. La administración de PostgreSQL se realiza mediante un cliente gráfico, como la extensión PostgreSQL de Visual Studio Code. La compilación y ejecución se realizan directamente con Maven y Java, por lo que no dependen de un IDE específico.

## 1. Requisitos

- JDK 22.
- Apache Maven.
- PostgreSQL instalado y en ejecución.
- Un cliente gráfico de PostgreSQL, como VS Code con la extensión PostgreSQL de Microsoft.

Las dependencias de la aplicación (Jackson, SQLite JDBC, PostgreSQL JDBC y FlatLaf) se descargan automáticamente mediante Maven.

## 2. Configurar la conexión administrativa de PostgreSQL

En el cliente gráfico de PostgreSQL, crear una conexión con los siguientes parámetros:

| Campo | Valor |
| --- | --- |
| Nombre de conexión | PostgreSQL Local (Admin) |
| Servidor / Host | `127.0.0.1` |
| Puerto | `5432` |
| Autenticación | Contraseña |
| Usuario | `postgres` |
| Contraseña | La contraseña administrativa establecida al instalar PostgreSQL |
| Base de datos | `postgres` |

El puerto 5432 es el predeterminado. En la extensión de VS Code puede dejarse la configuración avanzada sin cambios si PostgreSQL utiliza dicho puerto.

Conectar al servidor. Desde la base de datos `postgres`, abrir una nueva consulta mediante **New Query** en VS Code.

Se puede verificar la conexión mediante:

```sql
SELECT current_database(), current_user;
```

El resultado debe indicar la base de datos `postgres` y el usuario `postgres`.

## 3. Crear el rol y la base de datos

Abrir el archivo `database/postgresql/init.sql`, que contiene las instrucciones de inicialización:

```sql
-- Crear el usuario de la aplicación
CREATE ROLE smart_agriculture
    WITH LOGIN PASSWORD 'TU_CONTRASEÑA';

-- Crear la base de datos y asignar su propietario
CREATE DATABASE smart_agriculture
    OWNER smart_agriculture;
```

Sustituir `TU_CONTRASEÑA` por la contraseña que se utilizará para el rol de la aplicación. Ejecutar ambas sentencias desde la conexión administrativa **PostgreSQL Local (Admin)**, sobre la base de datos `postgres`.

Las sentencias deben ejecutarse por separado, con autocommit habilitado. PostgreSQL no permite ejecutar `CREATE DATABASE` dentro de una transacción explícita.

## 4. Verificar la creación

Consultar las bases de datos y los roles existentes:

```sql
SELECT datname
FROM pg_database
ORDER BY datname;
```

```sql
SELECT rolname
FROM pg_roles
ORDER BY rolname;
```

Comprobar el propietario de la base de datos:

```sql
SELECT datname AS database, pg_get_userbyid(datdba) AS owner
FROM pg_database
WHERE datname = 'smart_agriculture';
```

El propietario debe ser `smart_agriculture`.

## 5. Crear la conexión de la aplicación

Crear una segunda conexión en el cliente gráfico, ahora con el usuario exclusivo de la aplicación:

| Campo | Valor |
| --- | --- |
| Nombre de conexión | Smart Agriculture |
| Servidor / Host | `127.0.0.1` |
| Puerto | `5432` |
| Autenticación | Contraseña |
| Usuario | `smart_agriculture` |
| Contraseña | La definida en el paso anterior |
| Base de datos | `smart_agriculture` |

Abrir una nueva consulta sobre `smart_agriculture` desde esta conexión.

```sql
SELECT current_database(), current_user;
```

Ambos valores deben ser `smart_agriculture`.

## 6. Inicializar las tablas de PostgreSQL

Abrir `database/postgresql/schema.sql` y ejecutar su contenido completo desde la conexión **Smart Agriculture**, sobre la base de datos `smart_agriculture`.

No ejecutar el esquema desde la conexión administrativa, ya que las tablas deben pertenecer al rol de la aplicación.

Después de ejecutar el archivo, actualizar el explorador del cliente gráfico o utilizar:

```sql
SELECT tablename, tableowner
FROM pg_tables
WHERE schemaname = 'public'
ORDER BY tablename;
```

Se deben visualizar las tablas:

- `event_alerts`
- `processed_events`

Ambas deben tener como propietario a `smart_agriculture`.

Las bases de datos SQLite de los Gateways y sus tablas se crean automáticamente durante la ejecución en los modos BUFFERED y RESILIENT. No es necesario inicializarlas desde un cliente gráfico.

## 7. Configurar las credenciales del servidor Java

En el directorio `config/`, copiar el archivo `server.properties` y nombrar la copia `server.local.properties`.

El archivo local debe contener la configuración completa y la propiedad adicional `postgres.password`:

```properties
# Configuración del servidor
server.id=central
server.bind.host=127.0.0.1
server.port=6000
server.workers=8
read.timeout.ms=2000

# Conexión a PostgreSQL
postgres.host=127.0.0.1
postgres.port=5432
postgres.database=smart_agriculture
postgres.user=smart_agriculture
postgres.password=TU_CONTRASEÑA

# Umbrales para la generación de alertas
alert.soil.minimum=30
alert.temperature.maximum=35
alert.air.minimum=30

# Configuración del experimento
experiment.mode=RESILIENT
experiment.run.id=demo-001

# Simulación de pérdida de confirmaciones (ACK)
fault.drop.next.ack=false
```

En `postgres.password` se debe escribir la contraseña del rol `smart_agriculture`, no la contraseña administrativa. No se deben añadir comillas alrededor del valor.

El archivo `server.properties` se conserva sin contraseña. La aplicación carga el archivo completo que se proporciona como argumento, no combina automáticamente los dos archivos.

Comprobar que `.gitignore` incluya:

```gitignore
*.local.properties
```

## 8. Revisar las configuraciones de los Gateways

Los archivos `config/gateway-a.properties`, `config/gateway-b.properties` y `config/gateway-c.properties` ya contienen la topología predeterminada para una sola computadora.

| Nodo | Puerto de escucha P2P | Archivo SQLite |
| --- | --- | --- |
| Gateway A | 5001 | `data/gateway-a.db` |
| Gateway B | 5002 | `data/gateway-b.db` |
| Gateway C | 5003 | `data/gateway-c.db` |

Cada Gateway tiene un identificador único, una base SQLite distinta y la dirección del servidor en `127.0.0.1:6000`.

Comprobar que el servidor y los tres Gateways utilicen:

```properties
experiment.mode=RESILIENT
experiment.run.id=demo-001
```

No se requiere indicar credenciales PostgreSQL en los Gateways, pues solo el servidor accede a esa base de datos.

## 9. Compilar el proyecto

Desde el directorio raíz `smart-agriculture`, ejecutar:

```bash
mvn clean package
```

Al finalizar, Maven debe mostrar `BUILD SUCCESS`.

Los principales archivos generados son:

| Archivo | Propósito |
| --- | --- |
| `common/target/common-1.0.0.jar` | Biblioteca compartida. |
| `server/target/server-1.0.0-app.jar` | JAR ejecutable del servidor con sus dependencias. |
| `gateway/target/gateway-1.0.0-app.jar` | JAR ejecutable de los Gateways con sus dependencias. |

El módulo `common` no se ejecuta de manera independiente.

## 10. Ejecutar el servidor central

Abrir una terminal en la raíz del proyecto:

```bash
java -jar server/target/server-1.0.0-app.jar config/server.local.properties
```

Se debe abrir la ventana del servidor central. La recepción TCP debe aparecer activa y PostgreSQL debe aparecer disponible una vez comprobada la conexión.

Mantener esta terminal abierta.

## 11. Ejecutar los Gateways

Abrir tres terminales adicionales, todas situadas en la raíz del proyecto. Ejecutar un comando por terminal.

**Terminal 2 — Gateway A**

```bash
java -jar gateway/target/gateway-1.0.0-app.jar config/gateway-a.properties
```

**Terminal 3 — Gateway B**

```bash
java -jar gateway/target/gateway-1.0.0-app.jar config/gateway-b.properties
```

**Terminal 4 — Gateway C**

```bash
java -jar gateway/target/gateway-1.0.0-app.jar config/gateway-c.properties
```

Al iniciar los tres Gateways, deben abrirse sus respectivas ventanas. Con la configuración predeterminada, cada nodo comienza a generar mediciones y a enviarlas al servidor.

## 12. Verificar el funcionamiento

Comprobar en las ventanas que los Gateways generan y entregan mediciones al servidor, que los peers aparecen disponibles en modo RESILIENT y que PostgreSQL recibe los eventos.

Desde la conexión **Smart Agriculture**, ejecutar:

```sql
SELECT *
FROM processed_events
WHERE run_id = 'demo-001' AND mode = 'RESILIENT'
ORDER BY processed_at DESC
LIMIT 20;
```

```sql
SELECT a.*, e.event_id, e.sensor_id
FROM event_alerts a
JOIN processed_events e USING (processing_id)
WHERE e.run_id = 'demo-001' AND e.mode = 'RESILIENT'
ORDER BY a.created_at DESC
LIMIT 20;
```

Los datos deben aparecer a medida que se procesen eventos y se generen alertas.

## 13. Detener la aplicación

Para cerrar los procesos, presionar `Ctrl + C` en cada terminal. Es recomendable detener primero los Gateways y después el servidor.

[Volver al README general](README.md)