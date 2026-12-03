package smart_agriculture.gateway.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;

// Gestiona el registro de actividad reciente del Gateway.
final class ActivityLog {

    private static final Logger LOGGER = LoggerFactory.getLogger(ActivityLog.class);

    // Almacena los mensajes de actividad en orden cronológico.
    private final ArrayDeque<String> entries = new ArrayDeque<>();

    // Registra un mensaje en la consola y en el historial de actividad.
    synchronized void record(String message) {
        LOGGER.info("{}", message);
        entries.addLast(Instant.now() + "  " + message);

        // Conserva únicamente los 100 mensajes más recientes.
        if (entries.size() > 100) {
            entries.removeFirst();
        }
    }

    // Devuelve una copia no modificable del historial de actividad.
    synchronized List<String> snapshot() {
        return List.copyOf(entries);
    }
}