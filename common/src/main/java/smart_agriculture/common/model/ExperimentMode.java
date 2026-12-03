package smart_agriculture.common.model;

// Define los modos de funcionamiento del sistema distribuido.
public enum ExperimentMode {

    DIRECT,    // Envío directo sin almacenamiento local ni reintentos.
    BUFFERED,  // Almacenamiento local y reintentos de entrega.
    RESILIENT; // Almacenamiento local, reintentos, replicación P2P e idempotencia.

    // Determina si el modo seleccionado utiliza almacenamiento local.
    public boolean usesBuffer() {
        return this != DIRECT;
    }
}