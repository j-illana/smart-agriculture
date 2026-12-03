package smart_agriculture.server.service;

import smart_agriculture.common.network.TcpListener;
import smart_agriculture.server.config.ServerConfiguration;
import smart_agriculture.server.persistence.PostgresEventRepository;
import smart_agriculture.server.processing.EventProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.SQLException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

// Coordina la recepción de mensajes, el procesamiento de eventos y la supervisión de PostgreSQL.
public final class ServerService implements AutoCloseable {

    // Representa el estado de la base de datos y sus estadísticas de procesamiento.
    public record DatabaseStatus(String description, PostgresEventRepository.Statistics statistics) { }

    private static final Logger LOGGER = LoggerFactory.getLogger(ServerService.class);
    private final ServerConfiguration configuration;
    private final PostgresEventRepository repository;
    private final EventProcessor processor;

    // Ejecuta las tareas periódicas de supervisión y control de recepción.
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    // Mantiene los estados del servidor visibles entre los distintos hilos.
    private volatile boolean shouldReceive = true;
    private volatile String listenerStatus = "Detenida";
    private volatile DatabaseStatus databaseStatus = new DatabaseStatus("Sin verificar", null);

    private TcpListener listener;

    // Inicializa el servicio y el componente encargado de procesar los eventos.
    public ServerService(ServerConfiguration configuration, PostgresEventRepository repository) {
        this.configuration = configuration;
        this.repository = repository;
        processor = new EventProcessor(configuration.serverId(), configuration.experiment(), configuration.rules(), repository);
    }

    // Inicia la recepción TCP y las tareas periódicas del servidor.
    public synchronized void start() throws IOException {
        openListener();
        LOGGER.info("Ejecución {}, modo {}", configuration.experiment().runId(), configuration.experiment().mode());

        // Activa la simulación de pérdida de un ACK si está habilitada en la configuración.
        if (configuration.dropNextAcknowledgment()) {
            processor.dropNextAcknowledgment();
        }

        // Comprueba cada 200 ms si la recepción debe activarse o detenerse.
        scheduler.scheduleWithFixedDelay(this::applyReceptionControl, 200, 200, TimeUnit.MILLISECONDS);

        // Comprueba periódicamente la disponibilidad y las estadísticas de PostgreSQL.
        scheduler.scheduleWithFixedDelay(this::checkDatabase, 0, 1500, TimeUnit.MILLISECONDS);
    }

    // Solicita la activación o detención de la recepción de conexiones TCP.
    public void requestReception(boolean shouldReceive) {
        this.shouldReceive = shouldReceive;
    }

    // Devuelve el estado actual del receptor TCP.
    public String listenerStatus() {
        return listenerStatus;
    }

    // Devuelve el estado y las últimas estadísticas obtenidas de PostgreSQL.
    public DatabaseStatus databaseStatus() {
        return databaseStatus;
    }

    // Proporciona acceso al procesador de eventos.
    public EventProcessor processor() {
        return processor;
    }

    // Aplica los cambios solicitados sobre el estado de recepción del servidor.
    private synchronized void applyReceptionControl() {

        // Evita realizar modificaciones cuando el ejecutor está detenido.
        if (scheduler.isShutdown()) {
            return;
        }

        if (!shouldReceive) {
            closeListener();
        } else if (listener == null) {
            try {
                // Restablece la recepción TCP cuando se encuentra detenida.
                openListener();
            } catch (IOException exception) {

                // Registra el error únicamente cuando cambia el estado de recepción.
                if (!"No fue posible escuchar".equals(listenerStatus)) {
                    LOGGER.warn("No fue posible abrir el puerto de escucha: {}", exception.getMessage());
                }

                listenerStatus = "No fue posible escuchar";
            }
        }
    }

    // Inicia el receptor TCP con el número de trabajadores configurado.
    private void openListener() throws IOException {

        // Delega el procesamiento de los mensajes recibidos a EventProcessor.
        listener = new TcpListener(configuration.endpoint(), configuration.workers(), configuration.readTimeoutMillis(),
                processor::handleMessage);

        listenerStatus = "Activa";
        LOGGER.info("Recepción activa en {}", configuration.endpoint());
    }

    // Detiene la recepción TCP y libera los recursos del receptor.
    private void closeListener() {
        if (listener != null) {
            listener.close();
            listener = null;
            LOGGER.info("Recepción TCP detenida");
        }

        listenerStatus = "Detenida";
    }

    // Comprueba la disponibilidad de PostgreSQL y actualiza las estadísticas.
    private void checkDatabase() {
        try {
            var statistics = repository.statistics(configuration.experiment());

            // Registra el restablecimiento de la conexión con la base de datos.
            if (!"Disponible".equals(databaseStatus.description())) {
                LOGGER.info("PostgreSQL disponible; esquema de procesamiento accesible");
            }

            databaseStatus = new DatabaseStatus("Disponible", statistics);

        } catch (SQLException exception) {

            // Registra los problemas de acceso a PostgreSQL o a su esquema.
            if (!"No disponible o sin esquema".equals(databaseStatus.description())) {
                LOGGER.warn("PostgreSQL no disponible o sin esquema; estado SQL: {}", exception.getSQLState());
            }

            // Conserva las últimas estadísticas obtenidas correctamente.
            databaseStatus = new DatabaseStatus("No disponible o sin esquema", databaseStatus.statistics());
        }
    }

    // Detiene las tareas periódicas y cierra el receptor TCP.
    @Override
    public synchronized void close() {
        scheduler.shutdownNow();
        closeListener();
    }
}