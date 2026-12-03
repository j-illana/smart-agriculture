package smart_agriculture.common.model;

import java.time.Instant;
import java.util.UUID;

// Representa una medición agrícola generada por un sensor.
public record AgriculturalEvent(UUID eventId, String sensorId, String originGatewayId,
                                double temperature, double airHumidity, double soilHumidity,
                                Instant timestamp, String runId) {

    // Valida los datos del evento antes de permitir su creación.
    public AgriculturalEvent {
        if (eventId == null || timestamp == null || !validIdentifier(sensorId)
                || !validIdentifier(originGatewayId) || !validIdentifier(runId)
                || !Double.isFinite(temperature) || !validHumidity(airHumidity) || !validHumidity(soilHumidity)) {
            throw new IllegalArgumentException("Evento agrícola inválido");
        }
    }

    // Verifica que el identificador tenga entre 1 y 80 caracteres permitidos.
    public static boolean validIdentifier(String identifier) {
        return identifier != null && identifier.matches("[A-Za-z0-9_.-]{1,80}");
    }

    // Verifica que el porcentaje de humedad se encuentre entre 0 y 100.
    private static boolean validHumidity(double humidity) {
        return humidity >= 0 && humidity <= 100;
    }
}