package smart_agriculture.gateway.config;

import smart_agriculture.common.config.Settings;
import smart_agriculture.common.model.AgriculturalEvent;
import smart_agriculture.common.model.Experiment;
import smart_agriculture.common.network.Endpoint;
import smart_agriculture.common.network.TcpExchange;

import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

// Contiene los parámetros necesarios para configurar y ejecutar un Gateway.
public record GatewayConfiguration(String gatewayId, Endpoint endpoint, String serverId, Endpoint server,
                                   Map<String, Endpoint> peers, Experiment experiment, Path databasePath,
                                   Path journalDirectory, int sensorCount, int sensorIntervalMillis, long sensorSeed,
                                   int retryIntervalMillis, TcpExchange exchange, boolean generationEnabled,
                                   boolean serverCommunicationEnabled, boolean peerCommunicationEnabled) {

    // Valida los identificadores de los nodos y la configuración de los peers.
    public GatewayConfiguration {
        if (!AgriculturalEvent.validIdentifier(gatewayId) || gatewayId.length() > 75 || !AgriculturalEvent.validIdentifier(serverId)
                || peers.size() > 32 || peers.containsKey(gatewayId) || peers.containsKey(serverId)
                || gatewayId.equals(serverId) || peers.keySet().stream().anyMatch(identifier -> !AgriculturalEvent.validIdentifier(identifier))) {
            throw new IllegalArgumentException("Identificadores inválidos o más de 32 peers");
        }

        // Crea una copia ordenada del mapa de peers e impide su modificación.
        peers = Collections.unmodifiableMap(new TreeMap<>(peers));
    }

    // Construye la configuración del Gateway a partir de las propiedades del archivo.
    public static GatewayConfiguration from(Settings settings) {
        String gatewayId = settings.text("gateway.id", "A");
        Map<String, Endpoint> peers = new TreeMap<>();

        // Identifica dinámicamente los peers definidos en el archivo de configuración.
        for (String key : settings.keys()) {
            if (key.startsWith("peer.") && (key.endsWith(".host") || key.endsWith(".port"))) {
                String prefix = key.substring(0, key.lastIndexOf('.'));

                // Comprueba que cada peer tenga una dirección y un puerto definidos.
                if (!settings.keys().contains(prefix + ".host") || !settings.keys().contains(prefix + ".port")) {
                    throw new IllegalArgumentException("Falta la dirección o el puerto de " + prefix);
                }

                // Registra el identificador y la dirección de red del peer.
                peers.put(prefix.substring("peer.".length()), settings.endpoint(prefix + ".host", prefix + ".port", 5001));
            }
        }

        // Carga los parámetros de red, persistencia, simulación y comunicación.
        return new GatewayConfiguration(gatewayId, settings.endpoint("gateway.bind.host", "gateway.port", 5001),
                settings.text("server.id", "central"), settings.endpoint("server.host", "server.port", 6000),
                peers, settings.experiment(), Path.of(settings.text("database.path", "data/gateway-" + gatewayId + ".db")),
                Path.of(settings.text("journal.directory", "data/journal")), settings.integer("sensor.count", 5, 1, 1000),
                settings.integer("sensor.interval.ms", 2000, 50, 3600000), Long.parseLong(settings.text("sensor.seed", "42")),
                settings.integer("retry.interval.ms", 1000, 50, 60000),
                new TcpExchange(settings.integer("connection.timeout.ms", 1000, 50, 30000),
                        settings.integer("read.timeout.ms", 2000, 50, 30000)), settings.flag("sensor.enabled", true),
                settings.flag("server.communication.enabled", true), settings.flag("peer.communication.enabled", true));
    }
}