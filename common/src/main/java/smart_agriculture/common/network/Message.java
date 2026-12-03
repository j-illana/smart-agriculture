package smart_agriculture.common.network;

import smart_agriculture.common.model.AgriculturalEvent;
import smart_agriculture.common.model.Experiment;
import smart_agriculture.common.model.ExperimentMode;

import java.util.UUID;

// Representa los mensajes intercambiados entre los nodos del sistema distribuido.
public record Message(MessageType type, String senderId, String runId, ExperimentMode mode,
                      UUID eventId, AgriculturalEvent event, String detail) {

    // Valida la estructura y el contenido del mensaje.
    public Message {
        if (type == null || !AgriculturalEvent.validIdentifier(senderId)) {
            throw new IllegalArgumentException("Tipo o emisor inválido");
        }

        // Valida el identificador de ejecución y el modo de funcionamiento.
        new Experiment(runId, mode);

        // Determina si el tipo de mensaje requiere incluir un evento completo.
        boolean requiresEvent = type == MessageType.EVENT || type == MessageType.REPLICATE;

        // Determina qué tipos de mensajes requieren el identificador de un evento.
        boolean requiresEventId = switch (type) {
            case EVENT, REPLICATE, ACK, REPLICA_ACK, DELIVERED, DELIVERED_ACK -> true;
            default -> false;
        };

        // Comprueba que el contenido corresponda al tipo de mensaje y a la ejecución.
        if (requiresEvent != (event != null) || requiresEventId != (eventId != null)
                || (event != null && (!eventId.equals(event.eventId()) || !runId.equals(event.runId())))) {
            throw new IllegalArgumentException("Evento o identificador incompatible con el mensaje");
        }
    }

    // Construye un mensaje que contiene un evento agrícola completo.
    public static Message withEvent(MessageType type, String senderId, Experiment experiment, AgriculturalEvent event) {
        return new Message(type, senderId, experiment.runId(), experiment.mode(), event.eventId(), event, null);
    }

    // Construye un mensaje de control sin incluir un evento completo.
    public static Message signal(MessageType type, String senderId, Experiment experiment, UUID eventId, String detail) {
        return new Message(type, senderId, experiment.runId(), experiment.mode(), eventId, null, detail);
    }

    // Comprueba que el mensaje pertenezca a la misma ejecución y modo de funcionamiento.
    public boolean belongsTo(Experiment experiment) {
        return runId.equals(experiment.runId()) && mode == experiment.mode();
    }

    // Verifica que una respuesta corresponda al tipo, emisor, ejecución y evento esperados.
    public boolean confirms(MessageType expectedType, String expectedSender, Experiment experiment, UUID expectedEventId) {
        return type == expectedType && senderId.equals(expectedSender) && belongsTo(experiment)
                && java.util.Objects.equals(eventId, expectedEventId);
    }
}