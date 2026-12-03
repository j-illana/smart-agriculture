package smart_agriculture.server.config;

import smart_agriculture.common.config.Settings;
import smart_agriculture.common.model.AgriculturalEvent;
import smart_agriculture.common.model.Experiment;
import smart_agriculture.common.network.Endpoint;
import smart_agriculture.server.processing.AlertRules;

// Contiene los parámetros necesarios para configurar y ejecutar el servidor central.
public record ServerConfiguration(String serverId, Endpoint endpoint, Experiment experiment, int workers,
                                  int readTimeoutMillis, AlertRules rules, boolean dropNextAcknowledgment) {

    // Valida el identificador del servidor.
    public ServerConfiguration {
        if (!AgriculturalEvent.validIdentifier(serverId)) {
            throw new IllegalArgumentException("Identificador del servidor inválido");
        }
    }

    // Construye la configuración del servidor a partir del archivo de propiedades.
    public static ServerConfiguration from(Settings settings) {
        return new ServerConfiguration(
                // Identificador, dirección de red y configuración del experimento.
                settings.text("server.id", "central"),
                settings.endpoint("server.bind.host", "server.port", 6000),
                settings.experiment(),

                // Número de hilos trabajadores y tiempo máximo de lectura TCP.
                settings.integer("server.workers", 8, 1, 64),
                settings.integer("read.timeout.ms", 2000, 50, 30000),

                // Umbrales utilizados para generar alertas agrícolas.
                new AlertRules(Double.parseDouble(settings.text("alert.soil.minimum", "30")),
                        Double.parseDouble(settings.text("alert.temperature.maximum", "35")),
                        Double.parseDouble(settings.text("alert.air.minimum", "30"))),

                // Permite simular la pérdida de la siguiente confirmación de entrega.
                settings.flag("fault.drop.next.ack", false));
    }
}