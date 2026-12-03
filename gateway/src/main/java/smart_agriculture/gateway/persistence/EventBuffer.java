package smart_agriculture.gateway.persistence;

import smart_agriculture.common.model.AgriculturalEvent;
import smart_agriculture.common.model.Experiment;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

// Gestiona el almacenamiento local de eventos y su estado de entrega mediante SQLite.
public final class EventBuffer implements AutoCloseable {

    // Representa un evento almacenado, sus intentos de entrega y su estado.
    public record Entry(AgriculturalEvent event, int attempts, boolean isDelivered) { }

    // Contiene las estadísticas de almacenamiento y replicación del Gateway.
    public record Counts(long pending, long delivered, long replicas, long replicaReceipts) { }

    private final Connection connection;
    private final Experiment experiment;
    private final String gatewayId;

    // Inicializa la conexión con SQLite y crea las estructuras de almacenamiento.
    public EventBuffer(Path path, Experiment experiment, String gatewayId) throws SQLException, IOException {
        this.experiment = experiment;
        this.gatewayId = gatewayId;

        // Crea el directorio de almacenamiento si todavía no existe.
        Files.createDirectories(path.toAbsolutePath().getParent());
        connection = DriverManager.getConnection("jdbc:sqlite:" + path);

        try (var statement = connection.createStatement(); var schema = getClass().getResourceAsStream("/sqlite/schema.sql")) {

            // Configura el tiempo de espera ante bloqueos y habilita el modo WAL.
            statement.execute("PRAGMA busy_timeout = 3000");
            statement.execute("PRAGMA journal_mode = WAL");

            if (schema == null) {
                throw new IOException("No se encontró el esquema SQLite");
            }

            // Ejecuta las instrucciones SQL necesarias para inicializar la base de datos.
            for (String command : new String(schema.readAllBytes(), StandardCharsets.UTF_8).split(";")) {
                if (!command.isBlank()) {
                    statement.execute(command);
                }
            }
        } catch (IOException | SQLException exception) {
            connection.close();
            throw exception;
        }
    }

    // Almacena un evento localmente, evitando registros duplicados.
    public synchronized boolean store(AgriculturalEvent event) throws SQLException {
        if (!experiment.runId().equals(event.runId())) {
            throw new IllegalArgumentException("El evento pertenece a otra ejecución");
        }

        // Consulta si el evento ya cuenta con una confirmación de entrega.
        try (var statement = scopedStatement("""
                INSERT INTO buffered_events (run_id, mode, event_id, sensor_id, origin_gateway_id,
                    temperature, air_humidity, soil_humidity, generated_at, delivered_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, (SELECT delivered_at FROM delivery_marks
                    WHERE run_id = ? AND mode = ? AND event_id = ?))
                ON CONFLICT (run_id, mode, event_id) DO NOTHING
                """)) {
            statement.setString(3, event.eventId().toString());
            statement.setString(4, event.sensorId());
            statement.setString(5, event.originGatewayId());
            statement.setDouble(6, event.temperature());
            statement.setDouble(7, event.airHumidity());
            statement.setDouble(8, event.soilHumidity());
            statement.setString(9, event.timestamp().toString());
            statement.setString(10, experiment.runId());
            statement.setString(11, experiment.mode().name());
            statement.setString(12, event.eventId().toString());

            // Devuelve true si el evento se insertó correctamente.
            return statement.executeUpdate() == 1;
        }
    }

    // Registra un nuevo intento de entrega y actualiza su instante de ejecución.
    public synchronized int recordAttempt(UUID eventId) throws SQLException {
        try (var statement = scopedStatement("""
                UPDATE buffered_events SET attempts = attempts + 1, last_attempt_at = ?3
                WHERE run_id = ?1 AND mode = ?2 AND event_id = ?4 AND delivered_at IS NULL RETURNING attempts
                """)) {
            statement.setLong(3, System.currentTimeMillis());
            statement.setString(4, eventId.toString());

            // Devuelve el número actualizado de intentos o cero si no se modificó el evento.
            try (var rows = statement.executeQuery()) {
                return rows.next() ? rows.getInt(1) : 0;
            }
        }
    }

    // Marca un evento como entregado sin generar avisos para otros Gateways.
    public boolean markDelivered(UUID eventId) throws SQLException {
        return markDelivered(eventId, List.of());
    }

    // Registra la confirmación de entrega y genera los avisos correspondientes.
    public synchronized boolean markDelivered(UUID eventId, Collection<String> peersToNotify) throws SQLException {

        // Inicia una transacción para mantener la consistencia de las operaciones.
        connection.setAutoCommit(false);

        try (var mark = scopedStatement("""
                INSERT INTO delivery_marks (run_id, mode, event_id, delivered_at) VALUES (?, ?, ?, ?)
                ON CONFLICT (run_id, mode, event_id) DO NOTHING
                """); var update = scopedStatement("""
                UPDATE buffered_events SET delivered_at = ?4
                WHERE run_id = ?1 AND mode = ?2 AND event_id = ?3 AND delivered_at IS NULL
                """)) {
            String confirmationTime = Instant.now().toString();

            // Registra la confirmación de entrega evitando confirmaciones duplicadas.
            mark.setString(3, eventId.toString());
            mark.setString(4, confirmationTime);
            boolean isFirstConfirmation = mark.executeUpdate() == 1;

            // Actualiza el estado del evento almacenado localmente.
            update.setString(3, eventId.toString());
            update.setString(4, confirmationTime);
            update.executeUpdate();

            // Genera avisos para los peers únicamente en la primera confirmación.
            if (isFirstConfirmation && !peersToNotify.isEmpty()) {
                enqueueDeliveryNotices(eventId, peersToNotify);
            }

            connection.commit();
            return isFirstConfirmation;
        } catch (SQLException exception) {

            // Revierte las modificaciones si ocurre un error durante la transacción.
            connection.rollback();
            throw exception;
        } finally {
            connection.setAutoCommit(true);
        }
    }

    // Almacena los avisos de entrega que deberán enviarse a otros Gateways.
    private void enqueueDeliveryNotices(UUID eventId, Collection<String> peersToNotify) throws SQLException {

        // La confirmación y sus avisos se almacenan dentro de la misma transacción.
        try (var statement = scopedStatement("""
                INSERT INTO delivery_notices (run_id, mode, event_id, peer_id) VALUES (?, ?, ?, ?)
                """)) {
            statement.setString(3, eventId.toString());

            // Agrupa las inserciones correspondientes a los peers.
            for (String peerId : peersToNotify) {
                statement.setString(4, peerId);
                statement.addBatch();
            }

            statement.executeBatch();
        }
    }

    // Consulta los avisos de entrega pendientes de enviar a un peer específico.
    public synchronized List<UUID> pendingDeliveryNotices(String peerId, int limit) throws SQLException {
        try (var statement = scopedStatement("""
                SELECT event_id FROM delivery_notices WHERE run_id = ? AND mode = ? AND peer_id = ?
                ORDER BY rowid LIMIT ?
                """)) {
            statement.setString(3, peerId);
            statement.setInt(4, limit);

            var notices = new ArrayList<UUID>();
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    notices.add(UUID.fromString(rows.getString(1)));
                }
            }

            return List.copyOf(notices);
        }
    }

    // Elimina un aviso pendiente después de recibir su confirmación.
    public synchronized void confirmDeliveryNotice(UUID eventId, String peerId) throws SQLException {
        try (var statement = scopedStatement("""
                DELETE FROM delivery_notices WHERE run_id = ? AND mode = ? AND event_id = ? AND peer_id = ?
                """)) {
            statement.setString(3, eventId.toString());
            statement.setString(4, peerId);
            statement.executeUpdate();
        }
    }

    // Registra que un peer ha confirmado el almacenamiento de una réplica.
    public synchronized void confirmReplica(UUID eventId, String peerId) throws SQLException {
        try (var statement = scopedStatement("""
                INSERT INTO replica_receipts (run_id, mode, event_id, peer_id) VALUES (?, ?, ?, ?)
                ON CONFLICT (run_id, mode, event_id, peer_id) DO NOTHING
                """)) {
            statement.setString(3, eventId.toString());
            statement.setString(4, peerId);
            statement.executeUpdate();
        }
    }

    // Obtiene los eventos pendientes de entrega al servidor central.
    public synchronized List<Entry> pending(int limit) throws SQLException {

        // Prioriza los eventos con el intento de entrega más antiguo.
        try (var statement = scopedStatement("""
                SELECT * FROM buffered_events WHERE run_id = ? AND mode = ? AND delivered_at IS NULL
                ORDER BY COALESCE(last_attempt_at, queued_at), rowid LIMIT ?
                """)) {
            statement.setInt(3, limit);
            return readEntries(statement);
        }
    }

    // Obtiene los eventos propios pendientes de replicación en un peer.
    public synchronized List<Entry> pendingReplication(String peerId, int limit) throws SQLException {

        // Excluye los eventos entregados y aquellos cuya réplica ya fue confirmada.
        try (var statement = scopedStatement("""
                SELECT events.* FROM buffered_events events WHERE run_id = ? AND mode = ? AND delivered_at IS NULL
                AND origin_gateway_id = ? AND NOT EXISTS (SELECT 1 FROM replica_receipts receipts
                    WHERE receipts.run_id = events.run_id AND receipts.mode = events.mode
                    AND receipts.event_id = events.event_id AND receipts.peer_id = ?)
                ORDER BY events.rowid LIMIT ?
                """)) {
            statement.setString(3, gatewayId);
            statement.setString(4, peerId);
            statement.setInt(5, limit);

            return readEntries(statement);
        }
    }

    // Consulta los eventos almacenados más recientemente.
    public synchronized List<Entry> recent(int limit) throws SQLException {
        try (var statement = scopedStatement("""
                SELECT * FROM buffered_events WHERE run_id = ? AND mode = ? ORDER BY rowid DESC LIMIT ?
                """)) {
            statement.setInt(3, limit);
            return readEntries(statement);
        }
    }

    // Obtiene las estadísticas de eventos pendientes, entregados y replicados.
    public synchronized Counts counts() throws SQLException {
        try (var statement = scopedStatement("""
                SELECT COUNT(*) FILTER (WHERE delivered_at IS NULL), COUNT(delivered_at),
                COUNT(*) FILTER (WHERE origin_gateway_id <> ?3),
                (SELECT COUNT(*) FROM replica_receipts WHERE run_id = ?1 AND mode = ?2)
                FROM buffered_events WHERE run_id = ?1 AND mode = ?2
                """)) {
            statement.setString(3, gatewayId);

            try (var rows = statement.executeQuery()) {
                rows.next();
                return new Counts(rows.getLong(1), rows.getLong(2), rows.getLong(3), rows.getLong(4));
            }
        }
    }

    // Prepara una consulta asociada a la ejecución y al modo de funcionamiento actuales.
    private PreparedStatement scopedStatement(String sql) throws SQLException {
        var statement = connection.prepareStatement(sql);
        statement.setString(1, experiment.runId());
        statement.setString(2, experiment.mode().name());

        return statement;
    }

    // Reconstruye los eventos agrícolas a partir de los registros almacenados en SQLite.
    private List<Entry> readEntries(PreparedStatement statement) throws SQLException {
        List<Entry> entries = new ArrayList<>();

        try (var rows = statement.executeQuery()) {
            while (rows.next()) {
                var event = new AgriculturalEvent(UUID.fromString(rows.getString("event_id")), rows.getString("sensor_id"),
                        rows.getString("origin_gateway_id"), rows.getDouble("temperature"), rows.getDouble("air_humidity"),
                        rows.getDouble("soil_humidity"), Instant.parse(rows.getString("generated_at")), experiment.runId());

                entries.add(new Entry(event, rows.getInt("attempts"), rows.getString("delivered_at") != null));
            }
        }

        return List.copyOf(entries);
    }

    // Cierra la conexión con la base de datos SQLite.
    @Override
    public synchronized void close() throws SQLException {
        connection.close();
    }
}