package smart_agriculture.server.persistence;

import smart_agriculture.common.config.Settings;
import smart_agriculture.common.model.AgriculturalEvent;
import smart_agriculture.common.model.Experiment;
import smart_agriculture.common.model.ExperimentMode;
import smart_agriculture.server.processing.AlertType;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

// Gestiona el almacenamiento de eventos agrícolas y alertas en PostgreSQL.
public record PostgresEventRepository(DataSource dataSource) {

    // Contiene las estadísticas de eventos procesados, eventos únicos y alertas.
    public record Statistics(long processed, long uniqueEvents, long alerts) { }

    // Consulta base para insertar una medición agrícola.
    private static final String INSERT_EVENT = """
            INSERT INTO processed_events (run_id, mode, event_id, sensor_id, origin_gateway_id, sender_gateway_id,
                temperature, air_humidity, soil_humidity, generated_at, received_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    // Configura el origen de conexiones a PostgreSQL a partir de las propiedades del servidor.
    public static PostgresEventRepository from(Settings settings) {
        var source = new PGSimpleDataSource();

        // Obtiene los parámetros de conexión, dando prioridad a las variables de entorno.
        source.setServerNames(new String[]{settings.environment("PGHOST", "postgres.host", "127.0.0.1")});
        source.setPortNumbers(new int[]{Integer.parseInt(settings.environment("PGPORT", "postgres.port", "5432"))});
        source.setDatabaseName(settings.environment("PGDATABASE", "postgres.database", "smart_agriculture"));
        source.setUser(settings.environment("PGUSER", "postgres.user", "smart_agriculture"));
        source.setPassword(settings.environment("PGPASSWORD", "postgres.password", ""));

        // Establece los tiempos de espera de conexión, lectura y autenticación.
        source.setConnectTimeout(2);
        source.setSocketTimeout(4);
        source.setLoginTimeout(3);

        return new PostgresEventRepository(source);
    }

    // Almacena una medición y sus alertas dentro de una misma transacción.
    public boolean store(AgriculturalEvent event, ExperimentMode mode, String senderId, Instant receivedAt,
                         List<AlertType> alerts) throws SQLException {

        // Obtiene una conexión y deshabilita la confirmación automática de operaciones.
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);

            try {
                Long processingId = insertMeasurement(connection, event, mode, senderId, receivedAt);

                // Registra las alertas únicamente si se insertó una nueva medición.
                if (processingId != null) {
                    insertAlerts(connection, processingId, alerts);
                }

                // Confirma el almacenamiento del evento y sus alertas.
                connection.commit();

                return processingId != null;

            } catch (SQLException exception) {

                // Revierte las modificaciones si alguna operación de la transacción falla.
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    exception.addSuppressed(rollbackFailure);
                }

                throw exception;
            }
        }
    }

    // Inserta una medición y devuelve el identificador generado por PostgreSQL.
    private Long insertMeasurement(Connection connection, AgriculturalEvent event, ExperimentMode mode,
                                   String senderId, Instant receivedAt) throws SQLException {

        // Aplica la idempotencia únicamente en el modo RESILIENT mediante el índice único parcial.
        String conflictClause = mode == ExperimentMode.RESILIENT
                ? "ON CONFLICT (run_id, event_id) WHERE mode = 'RESILIENT' DO NOTHING " : "";

        try (var statement = connection.prepareStatement(INSERT_EVENT + conflictClause + "RETURNING processing_id")) {
            statement.setQueryTimeout(3);

            // Asigna los datos del evento y del Gateway que realizó el envío.
            statement.setString(1, event.runId());
            statement.setString(2, mode.name());
            statement.setObject(3, event.eventId());
            statement.setString(4, event.sensorId());
            statement.setString(5, event.originGatewayId());
            statement.setString(6, senderId);
            statement.setDouble(7, event.temperature());
            statement.setDouble(8, event.airHumidity());
            statement.setDouble(9, event.soilHumidity());

            // Registra los instantes de generación y recepción utilizando UTC.
            statement.setObject(10, event.timestamp().atOffset(ZoneOffset.UTC));
            statement.setObject(11, receivedAt.atOffset(ZoneOffset.UTC));

            // Devuelve el identificador del registro o null si se detectó un duplicado.
            try (var rows = statement.executeQuery()) {
                return rows.next() ? Long.valueOf(rows.getLong(1)) : null;
            }
        }
    }

    // Almacena las alertas asociadas a una medición procesada.
    private void insertAlerts(Connection connection, long processingId, List<AlertType> alerts) throws SQLException {

        // Evita ejecutar inserciones cuando no se generaron alertas.
        if (alerts.isEmpty()) {
            return;
        }

        try (var statement = connection.prepareStatement("INSERT INTO event_alerts (processing_id, alert_type) VALUES (?, ?)")) {
            statement.setQueryTimeout(3);

            // Agrupa las inserciones de alertas para ejecutarlas en un lote.
            for (AlertType alert : alerts) {
                statement.setLong(1, processingId);
                statement.setString(2, alert.name());
                statement.addBatch();
            }

            statement.executeBatch();
        }
    }

    // Consulta las estadísticas de procesamiento de la ejecución y modo actuales.
    public Statistics statistics(Experiment experiment) throws SQLException {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT COUNT(*), COUNT(DISTINCT event_id),
                    (SELECT COUNT(*) FROM event_alerts JOIN processed_events USING (processing_id)
                        WHERE run_id = ? AND mode = ?)
                FROM processed_events WHERE run_id = ? AND mode = ?
                """)) {
            statement.setQueryTimeout(3);

            // Limita las consultas a la ejecución y al modo de funcionamiento seleccionados.
            statement.setString(1, experiment.runId());
            statement.setString(2, experiment.mode().name());
            statement.setString(3, experiment.runId());
            statement.setString(4, experiment.mode().name());

            // Obtiene el total de registros procesados, eventos únicos y alertas generadas.
            try (var rows = statement.executeQuery()) {
                rows.next();
                return new Statistics(rows.getLong(1), rows.getLong(2), rows.getLong(3));
            }
        }
    }
}