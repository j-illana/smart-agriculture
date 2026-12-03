package smart_agriculture.gateway.service;

import smart_agriculture.common.model.AgriculturalEvent;
import smart_agriculture.common.model.ExperimentMode;
import smart_agriculture.common.network.Message;
import smart_agriculture.common.network.MessageType;
import smart_agriculture.common.network.TcpListener;
import smart_agriculture.gateway.config.GatewayConfiguration;
import smart_agriculture.gateway.persistence.EventBuffer;
import smart_agriculture.gateway.persistence.GenerationJournal;
import smart_agriculture.gateway.simulation.SensorSimulator;

import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

// Coordina la generación, almacenamiento, entrega y replicación de eventos del Gateway.
public final class GatewayService implements AutoCloseable {

    // Representa un evento y su estado para su visualización.
    public record EventRow(AgriculturalEvent event, String state) { }

    // Contiene la información de conexión y disponibilidad de un peer.
    public record PeerRow(String peerId, String host, int port, String status, Instant lastContact) { }

    // Agrupa las estadísticas y los eventos recientes del Gateway.
    public record Snapshot(long generated, long pending, long delivered, long replicas, long replicaReceipts,
                           long attempts, long retries, long maximumBacklog, List<EventRow> events) { }

    private final GatewayConfiguration configuration;
    private final SensorSimulator simulator;
    private final EventBuffer buffer;
    private final GenerationJournal journal;
    private final ActivityLog activity = new ActivityLog();
    private final PeerReplicationService replication;

    // Ejecuta las tareas periódicas del Gateway de manera concurrente.
    private final ScheduledExecutorService scheduler;

    // Cola temporal e historial de eventos utilizados en el modo DIRECT.
    private final ArrayBlockingQueue<AgriculturalEvent> directQueue = new ArrayBlockingQueue<>(512);
    private final LinkedHashMap<UUID, EventRow> directEvents = new LinkedHashMap<>();

    // Contadores que pueden actualizarse de forma segura desde distintos hilos.
    private final AtomicLong generated = new AtomicLong();
    private final AtomicLong attempts = new AtomicLong();
    private final AtomicLong retries = new AtomicLong();
    private final AtomicLong directDelivered = new AtomicLong();

    // Controla el cierre del Gateway y el estado de comunicación entre hilos.
    private final AtomicBoolean isClosed = new AtomicBoolean();
    private volatile boolean isServerCommunicationEnabled;
    private volatile String serverStatus = "Sin verificar";
    private volatile Snapshot snapshot = new Snapshot(0, 0, 0, 0, 0, 0, 0, 0, List.of());

    // Conserva temporalmente un evento cuando no puede completarse su almacenamiento.
    private AgriculturalEvent awaitingStorage;
    private boolean isAwaitingEventJournaled;

    private TcpListener listener;

    // Inicializa los componentes del Gateway según el modo de funcionamiento.
    public GatewayService(GatewayConfiguration configuration) throws SQLException, IOException {
        this.configuration = configuration;
        simulator = new SensorSimulator(configuration);
        isServerCommunicationEnabled = configuration.serverCommunicationEnabled();

        // El almacenamiento en SQLite solo se utiliza en BUFFERED y RESILIENT.
        buffer = configuration.experiment().mode().usesBuffer()
                ? new EventBuffer(configuration.databasePath(), configuration.experiment(), configuration.gatewayId()) : null;

        try {
            journal = new GenerationJournal(configuration);
        } catch (IOException exception) {

            // Libera la conexión con SQLite si no puede inicializarse el registro de eventos.
            if (buffer != null) {
                try {
                    buffer.close();
                } catch (SQLException closeFailure) {
                    exception.addSuppressed(closeFailure);
                }
            }
            throw exception;
        }

        // La replicación entre Gateways solo se habilita en el modo RESILIENT.
        replication = configuration.experiment().mode() == ExperimentMode.RESILIENT
                ? new PeerReplicationService(configuration, buffer, activity) : null;

        // Reserva hilos para las tres tareas principales y uno adicional por cada peer.
        scheduler = Executors.newScheduledThreadPool(3 + (replication == null ? 0 : configuration.peers().size()));
    }

    // Inicia la comunicación y las tareas periódicas del Gateway.
    public synchronized void start() throws IOException, SQLException {
        if (isClosed.get()) {
            throw new IllegalStateException("El Gateway ya está cerrado");
        }

        // Inicia el receptor TCP encargado de atender los mensajes P2P.
        if (replication != null) {
            listener = new TcpListener(configuration.endpoint(), 4, configuration.exchange().readTimeoutMillis(),
                    replication::receiveMessage);
        }

        // Recupera el estado inicial de los eventos almacenados.
        refreshSnapshot();
        activity.record("Gateway %s en %s; modo %s, ejecución %s; pendientes recuperados: %d".formatted(configuration.gatewayId(),
                configuration.endpoint(), configuration.experiment().mode(), configuration.experiment().runId(), snapshot.pending()));

        if (replication != null) {
            replication.start(scheduler);
        }

        // Programa las tareas de generación, entrega y actualización de estadísticas.
        scheduler.scheduleWithFixedDelay(this::generateEvents,
                0, configuration.sensorIntervalMillis(), TimeUnit.MILLISECONDS);
        scheduler.scheduleWithFixedDelay(this::deliverEvents, 0, configuration.retryIntervalMillis(), TimeUnit.MILLISECONDS);
        scheduler.scheduleWithFixedDelay(this::updateSnapshot, 0, 500, TimeUnit.MILLISECONDS);
    }

    // Activa o detiene la generación de mediciones simuladas.
    public void setGenerating(boolean isGenerating) {
        simulator.setGenerating(isGenerating);
        activity.record(isGenerating ? "Generación activa" : "Generación detenida");
    }

    // Indica si la generación de mediciones está habilitada.
    public boolean isGenerating() {
        return simulator.isGenerating();
    }

    // Permite simular la conexión o desconexión con el servidor central.
    public void setServerCommunicationEnabled(boolean isEnabled) {
        isServerCommunicationEnabled = isEnabled;
        changeServerStatus(isEnabled ? "Sin verificar" : "Desconexión simulada");
    }

    // Permite habilitar o deshabilitar la comunicación P2P.
    public void setPeerCommunicationEnabled(boolean isEnabled) {
        if (replication != null) {
            replication.setEnabled(isEnabled);
        }
    }

    // Devuelve el estado actual de la comunicación con el servidor.
    public String serverStatus() {
        return isServerCommunicationEnabled ? serverStatus : "Desconexión simulada";
    }

    // Devuelve las estadísticas y los eventos recientes del Gateway.
    public Snapshot snapshot() {
        return snapshot;
    }

    // Devuelve el historial reciente de actividad.
    public List<String> activity() {
        return activity.snapshot();
    }

    // Obtiene la información y el estado de los peers configurados.
    public List<PeerRow> peers() {
        if (replication == null) {
            return configuration.peers().entrySet().stream().map(peer -> new PeerRow(peer.getKey(), peer.getValue().host(),
                    peer.getValue().port(), "Conocido; P2P no aplica", null)).toList();
        }

        return replication.statuses().stream().map(peer -> new PeerRow(peer.peerId(), peer.endpoint().host(),
                peer.endpoint().port(), peer.status(), peer.lastContact())).toList();
    }

    // Genera nuevas mediciones cuando no existen eventos pendientes de almacenamiento.
    private void generateEvents() {
        if (awaitingStorage == null || persistAwaitingMeasurement()) {
            simulator.generateMeasurements(this::acceptMeasurement);
        }
    }

    // Recibe una medición generada por el simulador e inicia su almacenamiento.
    private boolean acceptMeasurement(AgriculturalEvent event) {
        generated.incrementAndGet();
        awaitingStorage = event;
        return persistAwaitingMeasurement();
    }

    // Registra el evento y lo almacena según el modo de funcionamiento.
    private boolean persistAwaitingMeasurement() {
        AgriculturalEvent event = awaitingStorage;

        try {
            // Registra el evento original una sola vez durante los reintentos de almacenamiento.
            if (!isAwaitingEventJournaled) {
                journal.record(event);
                isAwaitingEventJournaled = true;
            }

            if (buffer != null) {
                // Los modos BUFFERED y RESILIENT conservan los eventos en SQLite.
                buffer.store(event);
                activity.record("Evento %s generado y guardado en SQLite".formatted(event.eventId()));
            } else if (queueDirectEvent(event)) {
                // El modo DIRECT utiliza una cola temporal en memoria.
                activity.record("Evento %s generado para envío directo".formatted(event.eventId()));
            } else {
                // Se descarta el envío cuando la cola temporal está llena.
                recordDirectState(event, "Sin envío: cola llena");
                activity.record("Evento %s sin envío: cola directa llena".formatted(event.eventId()));
            }

            // Libera la referencia temporal después de completar el registro del evento.
            awaitingStorage = null;
            isAwaitingEventJournaled = false;
            return true;

        } catch (IOException | SQLException exception) {

            // Conserva el evento para reintentar su almacenamiento antes de generar otro.
            activity.record("Se reintentará guardar el evento %s antes de generar otro: %s".formatted(event.eventId(), exception.getMessage()));
            return false;
        }
    }

    // Coordina la entrega de eventos al servidor central.
    private void deliverEvents() {
        try {
            if (buffer == null) {
                deliverDirectEvents();
            } else if (canContactServer()) {

                // Recupera hasta 64 eventos pendientes de entrega.
                var pendingEvents = buffer.pending(64);

                if (pendingEvents.isEmpty()) {
                    checkServerAvailability();
                }

                for (EventBuffer.Entry entry : pendingEvents) {
                    if (!canContactServer()) {
                        break;
                    }

                    AgriculturalEvent event = entry.event();

                    // Registra el intento de entrega en SQLite.
                    int attemptNumber = buffer.recordAttempt(event.eventId());

                    if (attemptNumber == 0) {
                        continue;
                    }

                    // Identifica los intentos posteriores al primer envío.
                    if (attemptNumber > 1) {
                        retries.incrementAndGet();
                        activity.record("Reintento %d para %s".formatted(attemptNumber - 1, event.eventId()));
                    }

                    // Detiene el procesamiento del lote si no se confirma la entrega.
                    if (!sendEvent(event)) {
                        break;
                    }

                    // Registra la entrega confirmada y genera avisos P2P cuando corresponde.
                    buffer.markDelivered(event.eventId(), replication == null ? List.of() : configuration.peers().keySet());
                    activity.record("ACK recibido y entrega registrada para %s".formatted(event.eventId()));
                }
            }
        } catch (SQLException exception) {
            activity.record("Falló el acceso al buffer local: " + exception.getMessage());
        }
    }

    // Procesa los eventos del modo DIRECT sin persistencia de mediciones ni reintentos de entrega.
    private void deliverDirectEvents() {
        for (int eventNumber = 0; eventNumber < 64 && !Thread.currentThread().isInterrupted(); eventNumber++) {

            // Retira el siguiente evento de la cola temporal.
            AgriculturalEvent event = directQueue.poll();

            if (event == null) {
                if (eventNumber == 0 && canContactServer()) {
                    checkServerAvailability();
                }
                break;
            }

            // Intenta entregar el evento únicamente si la comunicación está habilitada.
            boolean isDelivered = canContactServer() && sendEvent(event);

            if (isDelivered) {
                directDelivered.incrementAndGet();
                activity.record("ACK recibido para %s".formatted(event.eventId()));
            }

            // Registra el resultado sin volver a colocar el evento en la cola.
            recordDirectState(event, isDelivered ? "Entregado" : "Sin confirmación; no se reintenta");
        }
    }

    // Envía un evento al servidor y verifica su confirmación de entrega.
    private boolean sendEvent(AgriculturalEvent event) {
        attempts.incrementAndGet();

        try {
            var request = Message.withEvent(MessageType.EVENT, configuration.gatewayId(), configuration.experiment(), event);
            Message response = configuration.exchange().sendMessage(configuration.server(), request);

            // Comprueba que el ACK corresponda al servidor, ejecución, modo y evento esperados.
            if (!response.confirms(MessageType.ACK, configuration.serverId(), configuration.experiment(), event.eventId())) {
                changeServerStatus("Sin ACK válido");
                activity.record("Entrega de %s sin confirmar: respuesta %s".formatted(event.eventId(), response.type()));
                return false;
            }

            changeServerStatus("Disponible");
            return true;

        } catch (IOException exception) {
            changeServerStatus("Sin respuesta TCP válida");
            activity.record("Entrega de %s sin confirmar por TCP".formatted(event.eventId()));
            return false;
        }
    }

    // Comprueba la disponibilidad del servidor mediante mensajes PING y PONG.
    private void checkServerAvailability() {
        try {
            var request = Message.signal(MessageType.PING, configuration.gatewayId(), configuration.experiment(), null, null);
            var response = configuration.exchange().sendMessage(configuration.server(), request);

            changeServerStatus(response.confirms(MessageType.PONG, configuration.serverId(), configuration.experiment(), null)
                    ? "Disponible por TCP" : "Respuesta incompatible");

        } catch (IOException exception) {
            changeServerStatus("Sin respuesta TCP válida");
        }
    }

    // Determina si el Gateway puede iniciar una comunicación con el servidor.
    private boolean canContactServer() {
        return isServerCommunicationEnabled && !isClosed.get() && !Thread.currentThread().isInterrupted();
    }

    // Actualiza el estado del servidor y registra únicamente los cambios.
    private synchronized void changeServerStatus(String status) {
        if (!status.equals(serverStatus)) {
            serverStatus = status;
            activity.record("Servidor central: " + status);
        }
    }

    // Actualiza el historial de eventos del modo DIRECT.
    private synchronized void recordDirectState(AgriculturalEvent event, String state) {
        directEvents.put(event.eventId(), new EventRow(event, state));

        // Limita el historial a los 100 eventos más recientes.
        if (directEvents.size() > 100) {
            directEvents.pollFirstEntry();
        }
    }

    // Añade un evento a la cola temporal sin bloquear el hilo de generación.
    private synchronized boolean queueDirectEvent(AgriculturalEvent event) {
        if (!directQueue.offer(event)) {
            return false;
        }

        recordDirectState(event, "En cola temporal");
        return true;
    }

    // Obtiene una copia del historial de eventos en orden inverso de inserción.
    private synchronized List<EventRow> recentDirectEvents() {
        return List.copyOf(new ArrayList<>(directEvents.reversed().values()));
    }

    // Actualiza las estadísticas del Gateway y registra los posibles errores.
    private void updateSnapshot() {
        try {
            refreshSnapshot();
        } catch (SQLException exception) {
            activity.record("No se pudieron actualizar las métricas locales: " + exception.getMessage());
        }
    }

    // Consolida las estadísticas y los eventos recientes según el modo de funcionamiento.
    private void refreshSnapshot() throws SQLException {
        var counts = buffer == null ? new EventBuffer.Counts(0, directDelivered.get(), 0, 0) : buffer.counts();

        var rows = buffer == null ? recentDirectEvents() : buffer.recent(100).stream()
                .map(entry -> new EventRow(entry.event(), entry.isDelivered() ? "Entregado" : "Pendiente")).toList();

        // Publica las métricas actuales y conserva el máximo de eventos pendientes observado.
        snapshot = new Snapshot(generated.get(), counts.pending(), counts.delivered(), counts.replicas(), counts.replicaReceipts(),
                attempts.get(), retries.get(), Math.max(snapshot.maximumBacklog(), counts.pending()), rows);
    }

    // Detiene el Gateway y libera los recursos utilizados.
    @Override
    public void close() {
        synchronized (this) {

            // Evita ejecutar el procedimiento de cierre más de una vez.
            if (!isClosed.compareAndSet(false, true)) {
                return;
            }

            simulator.setGenerating(false);

            if (listener != null) {
                listener.close();
            }

            // Solicita la interrupción de las tareas periódicas.
            scheduler.shutdownNow();
        }

        // Espera hasta tres segundos para que finalicen las tareas en ejecución.
        try {
            scheduler.awaitTermination(3, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }

        // Cierra el registro de eventos generados.
        try {
            journal.close();
        } catch (IOException exception) {
            activity.record("No se pudo cerrar el registro: " + exception.getMessage());
        }

        // Cierra la conexión con SQLite cuando se utiliza almacenamiento local.
        if (buffer != null) {
            try {
                buffer.close();
            } catch (SQLException exception) {
                activity.record("No se pudo cerrar SQLite: " + exception.getMessage());
            }
        }
    }
}