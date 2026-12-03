package smart_agriculture.gateway.persistence;

import smart_agriculture.common.model.AgriculturalEvent;
import smart_agriculture.gateway.config.GatewayConfiguration;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;

// Mantiene un registro de los eventos agrícolas originales generados por el Gateway.
public final class GenerationJournal implements AutoCloseable {

    private final BufferedWriter writer;

    // Inicializa el archivo CSV correspondiente al Gateway, modo y ejecución actuales.
    public GenerationJournal(GatewayConfiguration configuration) throws IOException {
        Files.createDirectories(configuration.journalDirectory());

        var experiment = configuration.experiment();
        var path = configuration.journalDirectory().resolve("%s_%s_%s.csv"
                .formatted(configuration.gatewayId(), experiment.mode(), experiment.runId()));

        // Crea el archivo si no existe o continúa escribiendo al final del archivo existente.
        writer = Files.newBufferedWriter(path, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    // Registra los datos de identificación del evento generado.
    public synchronized void record(AgriculturalEvent event) throws IOException {
        writer.write("%s,%s,%s,%s,%s%n".formatted(event.runId(), event.originGatewayId(), event.eventId(),
                event.sensorId(), event.timestamp()));

        // Envía el contenido pendiente del buffer de escritura al archivo.
        writer.flush();
    }

    // Cierra el archivo y libera los recursos utilizados.
    @Override
    public synchronized void close() throws IOException {
        writer.close();
    }
}