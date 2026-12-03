package smart_agriculture.common.network;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.TimeUnit;

// Gestiona el intercambio de mensajes mediante conexiones TCP.
public record TcpExchange(int connectionTimeoutMillis, int readTimeoutMillis) {

    // Tamaño máximo permitido para un mensaje: 16 KB.
    static final int MAX_MESSAGE_BYTES = 16_384;

    // Establece una conexión TCP, envía una solicitud y espera una respuesta.
    public Message sendMessage(Endpoint endpoint, Message request) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(endpoint.socketAddress(), connectionTimeoutMillis);
            writeMessage(socket, request);
            return readMessage(socket, readTimeoutMillis);
        }
    }

    // Serializa y envía un mensaje a través del socket.
    static void writeMessage(Socket socket, Message message) throws IOException {
        byte[] bytes = JsonSerializer.serialize(message);

        // Verifica que el mensaje no exceda el tamaño máximo permitido.
        if (bytes.length > MAX_MESSAGE_BYTES) {
            throw new IOException("Mensaje demasiado largo");
        }

        // Envía el contenido JSON seguido de un salto de línea como delimitador.
        var output = socket.getOutputStream();
        output.write(bytes);
        output.write('\n');
        output.flush();
    }

    // Recibe y deserializa un mensaje dentro del tiempo de lectura establecido.
    static Message readMessage(Socket socket, int timeoutMillis) throws IOException {

        // Calcula el límite temporal para recibir el mensaje completo.
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);

        var input = new BufferedInputStream(socket.getInputStream());
        var line = new ByteArrayOutputStream();

        // Lee los bytes recibidos hasta encontrar el delimitador del mensaje.
        while (line.size() <= MAX_MESSAGE_BYTES) {
            long remaining = deadline - System.nanoTime();

            // Comprueba si se agotó el tiempo disponible para la lectura.
            if (remaining <= 0) {
                throw new SocketTimeoutException("Tiempo de lectura agotado");
            }

            // Ajusta el tiempo de espera del socket al tiempo restante.
            socket.setSoTimeout((int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining)));

            int nextByte = input.read();

            // Detecta si la conexión se cerró antes de recibir el mensaje completo.
            if (nextByte == -1) {
                throw new IOException("Conexión cerrada sin un mensaje completo");
            }

            // El salto de línea indica el final del mensaje JSON.
            if (nextByte == '\n') {
                return JsonSerializer.deserialize(line.toByteArray(), Message.class);
            }

            line.write(nextByte);
        }

        throw new IOException("Mensaje demasiado largo");
    }
}