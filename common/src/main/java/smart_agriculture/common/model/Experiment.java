package smart_agriculture.common.model;

// Representa una ejecución del sistema y su modo de funcionamiento.
public record Experiment(String runId, ExperimentMode mode) {

    // Valida el identificador de la ejecución y comprueba que exista un modo de funcionamiento.
    public Experiment {
        if (!AgriculturalEvent.validIdentifier(runId) || mode == null) {
            throw new IllegalArgumentException("Ejecución o modo experimental inválido");
        }
    }
}