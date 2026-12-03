package smart_agriculture.gateway.service;

import smart_agriculture.common.network.Endpoint;
import smart_agriculture.common.network.Message;
import smart_agriculture.common.network.MessageType;
import smart_agriculture.gateway.config.GatewayConfiguration;
import smart_agriculture.gateway.persistence.EventBuffer;

import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

// Gestiona la replicación de eventos y el intercambio de avisos entre Gateways.
final class PeerReplicationService {

    // Representa el estado de conexión de un peer y su último contacto.
    record PeerStatus(String peerId, Endpoint endpoint, String status, Instant lastContact) { }

    private final GatewayConfiguration configuration;
    private final EventBuffer buffer;
    private final ActivityLog activity;
    private final List<PeerLink> links;

    // Controla la comunicación P2P y garantiza la visibilidad de su estado entre hilos.
    private volatile boolean isEnabled;

    // Inicializa el servicio y establece un enlace lógico por cada peer configurado.
    PeerReplicationService(GatewayConfiguration configuration, EventBuffer buffer, ActivityLog activity) {
        this.configuration = configuration;
        this.buffer = buffer;
        this.activity = activity;
        isEnabled = configuration.peerCommunicationEnabled();

        links = configuration.peers().entrySet().stream()
                .map(peer -> new PeerLink(peer.getKey(), peer.getValue())).toList();
    }

    // Programa una tarea periódica de comunicación para cada peer.
    void start(ScheduledExecutorService scheduler) {
        for (PeerLink link : links) {
            scheduler.scheduleWithFixedDelay(link::exchangePending, 0,
                    configuration.retryIntervalMillis(), TimeUnit.MILLISECONDS);
        }
    }

    // Obtiene el estado actual de los peers considerando las desconexiones simuladas.
    List<PeerStatus> statuses() {
        return links.stream().map(link -> {
            PeerStatus status = link.lastStatus;
            return isEnabled ? status : new PeerStatus(status.peerId(), status.endpoint(),
                    "Desconexión simulada", status.lastContact());
        }).toList();
    }

    // Habilita o deshabilita la comunicación entre Gateways.
    void setEnabled(boolean isEnabled) {
        this.isEnabled = isEnabled;
        activity.record(isEnabled ? "Comunicación P2P habilitada" : "Desconexión P2P simulada");
    }

    // Procesa los mensajes recibidos de otros Gateways.
    Message receiveMessage(Message request) {

        // No responde cuando la comunicación P2P está deshabilitada.
        if (!isEnabled) {
            return null;
        }

        // Comprueba que el emisor sea un peer conocido y pertenezca a la misma ejecución y modo.
        if (!request.belongsTo(configuration.experiment()) || !configuration.peers().containsKey(request.senderId())) {
            return response(MessageType.ERROR, null, "Peer, ejecución o modo incompatible");
        }

        try {
            return switch (request.type()) {

                // Responde a las solicitudes de comprobación de disponibilidad.
                case PING -> response(MessageType.PONG, null, null);

                // Recibe y almacena una réplica de un evento agrícola.
                case REPLICATE -> {

                    // Solo permite recibir réplicas directamente del Gateway que originó el evento.
                    if (!request.senderId().equals(request.event().originGatewayId())) {
                        yield response(MessageType.ERROR, null, "Solo puede replicar el Gateway de origen");
                    }

                    if (buffer.store(request.event())) {
                        activity.record("Réplica %s almacenada desde %s".formatted(request.eventId(), request.senderId()));
                    }

                    // Confirma la recepción de la réplica, incluso si ya estaba almacenada.
                    yield response(MessageType.REPLICA_ACK, request.eventId(), null);
                }

                // Registra que un evento ya fue entregado al servidor central.
                case DELIVERED -> {
                    if (buffer.markDelivered(request.eventId())) {
                        activity.record("Entrega %s notificada por %s".formatted(request.eventId(), request.senderId()));
                    }

                    // Confirma la recepción y el registro del aviso de entrega.
                    yield response(MessageType.DELIVERED_ACK, request.eventId(), null);
                }

                // Rechaza los tipos de mensajes que no corresponden a la comunicación P2P.
                default -> response(MessageType.ERROR, null, "Mensaje no admitido por el Gateway");
            };
        } catch (SQLException exception) {
            activity.record("Falló el almacenamiento local de un mensaje P2P: " + exception.getMessage());

            // Notifica el error sin confirmar una operación de almacenamiento que no pudo completarse.
            return response(MessageType.ERROR, null, "No se completó el almacenamiento local");
        }
    }

    // Construye un mensaje de control con la identidad y ejecución del Gateway local.
    private Message response(MessageType type, UUID eventId, String detail) {
        return Message.signal(type, configuration.gatewayId(), configuration.experiment(), eventId, detail);
    }

    // Gestiona la comunicación individual con un peer.
    private final class PeerLink {

        private final String peerId;
        private final Endpoint endpoint;

        // Mantiene el estado de conexión visible para los demás hilos.
        private volatile PeerStatus lastStatus;

        // Inicializa el enlace sin asumir que el peer se encuentra disponible.
        PeerLink(String peerId, Endpoint endpoint) {
            this.peerId = peerId;
            this.endpoint = endpoint;
            lastStatus = new PeerStatus(peerId, endpoint, "Conocido, sin verificar", null);
        }

        // Envía periódicamente los avisos de entrega y las réplicas pendientes.
        void exchangePending() {
            if (!isEnabled) {
                return;
            }

            try {
                // Comprueba la disponibilidad del peer antes de enviar información.
                exchange(response(MessageType.PING, null, null), MessageType.PONG);

                // Envía primero hasta 32 avisos de entrega pendientes.
                for (UUID eventId : buffer.pendingDeliveryNotices(peerId, 32)) {
                    if (!canSend()) {
                        break;
                    }

                    exchange(response(MessageType.DELIVERED, eventId, null), MessageType.DELIVERED_ACK);

                    // Elimina el aviso pendiente después de recibir una confirmación válida.
                    buffer.confirmDeliveryNotice(eventId, peerId);
                }

                // Envía hasta 32 eventos propios pendientes de replicación.
                for (EventBuffer.Entry entry : buffer.pendingReplication(peerId, 32)) {
                    if (!canSend()) {
                        break;
                    }

                    var request = Message.withEvent(MessageType.REPLICATE, configuration.gatewayId(),
                            configuration.experiment(), entry.event());

                    exchange(request, MessageType.REPLICA_ACK);

                    // Registra la confirmación de la réplica en SQLite.
                    buffer.confirmReplica(request.eventId(), peerId);
                    activity.record("Réplica %s confirmada por %s".formatted(request.eventId(), peerId));
                }
            } catch (IOException exception) {

                // Marca al peer como no disponible y conserva los envíos pendientes para otro intento.
                changeStatus("No disponible", lastStatus.lastContact());

            } catch (SQLException exception) {
                activity.record("Error local al replicar hacia %s: %s".formatted(peerId, exception.getMessage()));
            }
        }

        // Comprueba que la comunicación esté habilitada y que el hilo no haya sido interrumpido.
        private boolean canSend() {
            return isEnabled && !Thread.currentThread().isInterrupted();
        }

        // Intercambia un mensaje TCP con el peer y valida la respuesta recibida.
        private void exchange(Message request, MessageType expectedType) throws IOException {
            Message acknowledgment = configuration.exchange().sendMessage(endpoint, request);

            // Verifica el tipo de respuesta, el emisor, la ejecución, el modo y el UUID esperado.
            if (!acknowledgment.confirms(expectedType, peerId, configuration.experiment(), request.eventId())) {
                throw new IOException("Respuesta P2P inválida");
            }

            // Actualiza el estado y el instante del último contacto exitoso.
            changeStatus("Disponible", Instant.now());
        }

        // Actualiza el estado del peer y registra únicamente los cambios de disponibilidad.
        private void changeStatus(String status, Instant lastContact) {
            if (!lastStatus.status().equals(status)) {
                activity.record("Peer %s: %s".formatted(peerId, status));
            }

            lastStatus = new PeerStatus(peerId, endpoint, status, lastContact);
        }
    }
}