package smart_agriculture.gateway.simulation;

import smart_agriculture.common.model.AgriculturalEvent;
import smart_agriculture.gateway.config.GatewayConfiguration;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.function.Predicate;

// Simula la generación de mediciones agrícolas mediante sensores virtuales.
public final class SensorSimulator {

    // Representa un sensor con su identificador y generador de números pseudoaleatorios.
    private record Sensor(String sensorId, SplittableRandom random) { }

    private final List<Sensor> sensors = new ArrayList<>();
    private final GatewayConfiguration configuration;

    // Controla la generación de mediciones y garantiza la visibilidad de su estado entre hilos.
    private volatile boolean isGenerating;

    // Inicializa los sensores virtuales de acuerdo con la configuración del Gateway.
    public SensorSimulator(GatewayConfiguration configuration) {
        this.configuration = configuration;
        isGenerating = configuration.generationEnabled();

        // Combina la semilla configurada con el identificador del Gateway.
        long gatewaySeed = configuration.sensorSeed() ^ ((long) configuration.gatewayId().hashCode() << 32);
        var random = new SplittableRandom(gatewaySeed);

        // Asigna a cada sensor un identificador y un generador pseudoaleatorio independiente.
        for (int number = 1; number <= configuration.sensorCount(); number++) {
            sensors.add(new Sensor(configuration.gatewayId() + "-" + number, random.split()));
        }
    }

    // Genera una medición agrícola por cada sensor virtual.
    public void generateMeasurements(Predicate<AgriculturalEvent> acceptMeasurement) {
        for (Sensor sensor : sensors) {

            // Detiene la generación si está deshabilitada o el hilo ha sido interrumpido.
            if (!isGenerating || Thread.currentThread().isInterrupted()) {
                return;
            }

            // Genera un evento con UUID, temperatura, humedad ambiental y humedad del suelo.
            var event = new AgriculturalEvent(UUID.randomUUID(), sensor.sensorId(), configuration.gatewayId(),
                    sensor.random().nextDouble(15, 40), sensor.random().nextDouble(20, 90),
                    sensor.random().nextDouble(10, 80), Instant.now(), configuration.experiment().runId());

            // Detiene la generación si el servicio no puede aceptar la medición.
            if (!acceptMeasurement.test(event)) {
                return;
            }
        }
    }

    // Activa o desactiva la generación de mediciones.
    public void setGenerating(boolean isGenerating) {
        this.isGenerating = isGenerating;
    }

    // Indica si la generación de mediciones se encuentra habilitada.
    public boolean isGenerating() {
        return isGenerating;
    }
}