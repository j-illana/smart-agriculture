package smart_agriculture.server.processing;

import smart_agriculture.common.model.AgriculturalEvent;
import smart_agriculture.common.model.Experiment;
import smart_agriculture.common.network.Message;
import smart_agriculture.common.network.MessageType;
import smart_agriculture.server.persistence.PostgresEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

// Gestiona el procesamiento de eventos, la generación de alertas y las confirmaciones de entrega.
public final class EventProcessor {

    // Representa un evento procesado, su emisor, el instante de finalización y sus alertas.
    public record Processed(AgriculturalEvent event, String senderId, Instant completedAt, List<AlertType> alerts) { }

    // Agrupa las estadísticas de procesamiento y los eventos recientes del servidor.
    public record Snapshot(long received, long duplicatesSuppressed, long acknowledgmentsDropped,
                           double averageLatencyMillis, List<Processed> recentEvents) { }

    private static final Logger LOGGER = LoggerFactory.getLogger(EventProcessor.class);
    private final String serverId;
    private final Experiment experiment;
    private final AlertRules rules;
    private final PostgresEventRepository repository;

    // Indicador atómico utilizado para simular la pérdida de una confirmación.
    private final AtomicBoolean dropNextAcknowledgment = new AtomicBoolean();

    // Contadores que pueden actualizarse de forma segura desde distintos hilos.
    private final AtomicLong received = new AtomicLong();
    private final AtomicLong duplicatesSuppressed = new AtomicLong();
    private final AtomicLong acknowledgmentsDropped = new AtomicLong();

    // Historial de eventos procesados y datos para calcular la latencia promedio.
    private final ArrayDeque<Processed> recentEvents = new ArrayDeque<>();
    private long completedCount;
    private double totalLatencyMillis;

    // Inicializa los componentes necesarios para procesar y almacenar eventos.
    public EventProcessor(String serverId, Experiment experiment, AlertRules rules, PostgresEventRepository repository) {
        this.serverId = serverId;
        this.experiment = experiment;
        this.rules = rules;
        this.repository = repository;
    }

    // Activa la simulación de pérdida del próximo ACK de una nueva medición almacenada.
    public void dropNextAcknowledgment() {
        dropNextAcknowledgment.set(true);
        LOGGER.info("Se omitirá el próximo ACK correspondiente a una nueva medición almacenada");
    }

    // Indica si está pendiente la simulación de pérdida de un ACK.
    public boolean isAcknowledgmentDropArmed() {
        return dropNextAcknowledgment.get();
    }

    // Procesa los mensajes recibidos por el servidor central.
    public Message handleMessage(Message request) {

        // Verifica que el mensaje corresponda a la misma ejecución y modo de funcionamiento.
        if (!request.belongsTo(experiment)) {
            return error("La ejecución o el modo no coincide con el servidor");
        }

        // Responde a las solicitudes de comprobación de disponibilidad.
        if (request.type() == MessageType.PING) {
            return Message.signal(MessageType.PONG, serverId, experiment, null, null);
        }

        // Rechaza mensajes que no correspondan al protocolo del servidor central.
        if (request.type() != MessageType.EVENT) {
            return error("El servidor solo acepta EVENT y PING");
        }

        // Registra la recepción del evento y evalúa las reglas de alerta.
        Instant receivedAt = Instant.now();
        received.incrementAndGet();
        AgriculturalEvent event = request.event();
        List<AlertType> alerts = rules.evaluate(event);

        boolean inserted;

        try {
            // Almacena el evento y sus alertas mediante una transacción en PostgreSQL.
            inserted = repository.store(event, experiment.mode(), request.senderId(), receivedAt, alerts);

        } catch (SQLException exception) {

            // Notifica el error sin confirmar una operación de almacenamiento fallida.
            LOGGER.warn("Evento {} sin confirmar: falló PostgreSQL (estado SQL: {})", event.eventId(), exception.getSQLState());
            return error("No se completó el almacenamiento en PostgreSQL");
        }

        if (inserted) {

            // Registra las estadísticas y el historial de la nueva medición almacenada.
            recordCompletion(new Processed(event, request.senderId(), Instant.now(), alerts));

            LOGGER.info("Evento {} de {} procesado desde {}; alertas: {}", event.eventId(), event.originGatewayId(),
                    request.senderId(), alerts.size());

            // Simula la pérdida de un ACK después de confirmar la transacción.
            // La operación atómica garantiza que solo un hilo consuma esta activación.
            if (dropNextAcknowledgment.compareAndSet(true, false)) {
                acknowledgmentsDropped.incrementAndGet();
                LOGGER.info("ACK de {} omitido después del commit", event.eventId());
                return null;
            }

        } else {

            // Registra los duplicados detectados mediante la idempotencia del modo RESILIENT.
            duplicatesSuppressed.incrementAndGet();
            LOGGER.info("Duplicado {} reconocido desde {}; se confirma sin repetir efectos", event.eventId(), request.senderId());
        }

        // Confirma tanto los eventos recién almacenados como los duplicados reconocidos.
        return Message.signal(MessageType.ACK, serverId, experiment, event.eventId(), inserted ? "Almacenado" : "Ya almacenado");
    }

    // Construye un mensaje de error con su descripción correspondiente.
    private Message error(String description) {
        return Message.signal(MessageType.ERROR, serverId, experiment, null, description);
    }

    // Actualiza de forma sincronizada las estadísticas y el historial de procesamiento.
    private synchronized void recordCompletion(Processed processed) {
        completedCount++;

        // Acumula el tiempo transcurrido desde la generación del evento hasta su procesamiento.
        totalLatencyMillis += Duration.between(processed.event().timestamp(), processed.completedAt()).toMillis();

        // Agrega el evento al inicio del historial.
        recentEvents.addFirst(processed);

        // Conserva únicamente los 100 eventos procesados más recientes.
        if (recentEvents.size() > 100) {
            recentEvents.removeLast();
        }
    }

    // Devuelve las estadísticas actuales y una copia no modificable del historial.
    public synchronized Snapshot snapshot() {
        return new Snapshot(received.get(), duplicatesSuppressed.get(), acknowledgmentsDropped.get(),
                completedCount == 0 ? Double.NaN : totalLatencyMillis / completedCount, List.copyOf(recentEvents));
    }
}