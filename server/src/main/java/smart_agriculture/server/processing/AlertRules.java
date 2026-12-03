package smart_agriculture.server.processing;

import smart_agriculture.common.model.AgriculturalEvent;

import java.util.ArrayList;
import java.util.List;

// Define las reglas utilizadas para generar alertas a partir de las mediciones agrícolas.
public record AlertRules(double minimumSoilHumidity, double maximumTemperature, double minimumAirHumidity) {

    // Valida los rangos de humedad y comprueba que el umbral de temperatura sea finito.
    public AlertRules {
        if (!(minimumSoilHumidity >= 0 && minimumSoilHumidity <= 100)
                || !(minimumAirHumidity >= 0 && minimumAirHumidity <= 100) || !Double.isFinite(maximumTemperature)) {
            throw new IllegalArgumentException("Umbrales de alerta inválidos");
        }
    }

    // Evalúa las mediciones del evento de acuerdo con los umbrales configurados.
    public List<AlertType> evaluate(AgriculturalEvent event) {
        List<AlertType> alerts = new ArrayList<>();

        // Genera una alerta cuando la humedad del suelo es inferior al mínimo establecido.
        if (event.soilHumidity() < minimumSoilHumidity) {
            alerts.add(AlertType.LOW_SOIL_HUMIDITY);
        }

        // Genera una alerta cuando la temperatura supera el máximo establecido.
        if (event.temperature() > maximumTemperature) {
            alerts.add(AlertType.HIGH_TEMPERATURE);
        }

        // Genera una alerta cuando la humedad ambiental es inferior al mínimo establecido.
        if (event.airHumidity() < minimumAirHumidity) {
            alerts.add(AlertType.LOW_AIR_HUMIDITY);
        }

        // Devuelve una lista no modificable con las alertas generadas.
        return List.copyOf(alerts);
    }
}