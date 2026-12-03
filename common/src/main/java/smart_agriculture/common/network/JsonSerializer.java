package smart_agriculture.common.network;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.io.IOException;

// Gestiona la conversión de objetos Java a JSON y viceversa mediante Jackson.
public final class JsonSerializer {

    // Configura el serializador compartido para el tratamiento y validación de JSON.
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);

    // Evita la creación de instancias de esta clase de utilidad.
    private JsonSerializer() { }

    // Convierte un objeto Java en una representación JSON mediante un arreglo de bytes.
    public static byte[] serialize(Object object) throws IOException {
        return MAPPER.writeValueAsBytes(object);
    }

    // Convierte el contenido JSON recibido en un objeto del tipo especificado.
    public static <Type> Type deserialize(byte[] json, Class<Type> targetType) throws IOException {
        Type result = MAPPER.readValue(json, targetType);

        // Rechaza contenidos JSON que representen un objeto nulo.
        if (result == null) {
            throw new IOException("El contenido JSON no puede ser nulo");
        }
        return result;
    }
}