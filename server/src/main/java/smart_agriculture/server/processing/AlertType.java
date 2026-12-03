package smart_agriculture.server.processing;

// Define los tipos de alertas que puede generar el servidor central.
public enum AlertType {

    LOW_SOIL_HUMIDITY("Humedad del suelo insuficiente"),
    HIGH_TEMPERATURE("Temperatura elevada"),
    LOW_AIR_HUMIDITY("Humedad ambiental baja");

    // Contiene la descripción de cada tipo de alerta.
    private final String description;

    // Asigna una descripción al tipo de alerta.
    AlertType(String description) {
        this.description = description;
    }

    // Devuelve la descripción de la alerta para su visualización.
    public String description() {
        return description;
    }
}