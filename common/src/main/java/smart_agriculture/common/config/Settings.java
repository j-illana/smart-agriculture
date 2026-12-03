package smart_agriculture.common.config;

import smart_agriculture.common.model.Experiment;
import smart_agriculture.common.model.ExperimentMode;
import smart_agriculture.common.network.Endpoint;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.Set;

// Gestiona la lectura y validación de los parámetros de configuración.
public record Settings(Properties properties) {

    // Carga las propiedades desde un archivo de configuración.
    public static Settings load(Path path) throws IOException {
        Properties properties = new Properties();
        try (var reader = Files.newBufferedReader(path)) {
            properties.load(reader);
        }
        return new Settings(properties);
    }

    // Obtiene una propiedad de texto o su valor predeterminado.
    public String text(String key, String fallback) {
        return properties.getProperty(key, fallback).strip();
    }

    // Da prioridad a la variable de entorno sobre la propiedad del archivo.
    public String environment(String name, String key, String fallback) {
        return System.getenv().getOrDefault(name, text(key, fallback));
    }

    // Obtiene un valor entero y verifica que se encuentre dentro del rango permitido.
    public int integer(String key, int fallback, int minimum, int maximum) {
        int number = Integer.parseInt(text(key, Integer.toString(fallback)));
        if (number < minimum || number > maximum) {
            throw new IllegalArgumentException("Valor fuera de rango: " + key);
        }
        return number;
    }

    // Obtiene un valor booleano y rechaza valores distintos de true y false.
    public boolean flag(String key, boolean fallback) {
        return switch (text(key, Boolean.toString(fallback))) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException("Valor booleano inválido: " + key);
        };
    }

    // Construye una dirección de red y valida el número de puerto.
    public Endpoint endpoint(String hostKey, String portKey, int defaultPort) {
        return new Endpoint(text(hostKey, "127.0.0.1"), integer(portKey, defaultPort, 1, 65535));
    }

    // Obtiene el identificador de ejecución y el modo de funcionamiento del sistema.
    public Experiment experiment() {
        return new Experiment(environment("AGRI_RUN_ID", "experiment.run.id", "demo-001"),
                ExperimentMode.valueOf(environment("AGRI_MODE", "experiment.mode", "RESILIENT")));
    }

    // Devuelve el conjunto de claves presentes en el archivo de configuración.
    public Set<String> keys() {
        return properties.stringPropertyNames();
    }
}