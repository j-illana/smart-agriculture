package smart_agriculture.common.network;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

// Gestiona la recepción y el procesamiento concurrente de conexiones TCP.
public final class TcpListener implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(TcpListener.class);

    private final ServerSocket listener;
    private final ThreadPoolExecutor workers;

    // Mantiene un registro de las conexiones abiertas de forma segura entre hilos.
    private final Set<Socket> connections = ConcurrentHashMap.newKeySet();

    public TcpListener(Endpoint endpoint, int workersCount, int readTimeoutMillis,
                       Function<Message, Message> handleMessage) throws IOException {

        // Configura el socket de escucha en la dirección y puerto establecidos.
        listener = new ServerSocket();
        try {
            listener.setReuseAddress(true);
            listener.bind(endpoint.socketAddress());
        } catch (IOException | RuntimeException exception) {
            listener.close();
            throw exception;
        }

        // Crea un grupo fijo de hilos con una cola limitada de tareas pendientes.
        workers = new ThreadPoolExecutor(workersCount, workersCount, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(workersCount * 8));

        // Inicia un hilo independiente para aceptar conexiones entrantes.
        Thread.ofPlatform().daemon().name("tcp-listener").start(() -> acceptConnections(readTimeoutMillis, handleMessage));
    }

    // Devuelve el puerto en el que se encuentra escuchando el socket.
    public int port() {
        return listener.getLocalPort();
    }

    // Recibe conexiones TCP y delega su procesamiento al grupo de hilos.
    private void acceptConnections(int readTimeoutMillis, Function<Message, Message> handleMessage) {
        while (!listener.isClosed()) {
            try {
                Socket connection = listener.accept();
                connections.add(connection);

                try {
                    // Asigna la conexión a una tarea de procesamiento.
                    workers.execute(() -> handleConnection(connection, readTimeoutMillis, handleMessage));
                } catch (RejectedExecutionException exception) {

                    // Cierra la conexión cuando el ejecutor no puede aceptar más tareas.
                    connections.remove(connection);
                    closeSocket(connection);
                }
            } catch (IOException exception) {

                // Detiene el receptor si ocurre un error inesperado durante la aceptación.
                if (!listener.isClosed()) {
                    LOGGER.warn("Falló la aceptación TCP: {}", exception.getMessage());
                    close();
                }
            }
        }
    }

    // Procesa una solicitud recibida y envía la respuesta correspondiente.
    private void handleConnection(Socket connection, int timeoutMillis, Function<Message, Message> handleMessage) {
        try (connection) {

            // Recibe el mensaje y lo procesa mediante la función proporcionada.
            Message request = TcpExchange.readMessage(connection, timeoutMillis);
            Message response = handleMessage.apply(request);

            // Envía una respuesta únicamente cuando existe.
            if (response != null) {
                TcpExchange.writeMessage(connection, response);
            }
        } catch (IOException | RuntimeException exception) {
            LOGGER.debug("Conexión TCP interrumpida o mensaje inválido: {}", exception.getMessage());
        } finally {

            // Retira la conexión del registro al finalizar su procesamiento.
            connections.remove(connection);
        }
    }

    // Detiene la recepción de conexiones y libera los recursos utilizados.
    @Override
    public void close() {
        try {
            listener.close();
        } catch (IOException ignored) { }

        // Solicita la interrupción de los hilos y descarta las tareas pendientes.
        workers.shutdownNow();

        // Cierra las conexiones restantes y limpia su registro.
        connections.forEach(TcpListener::closeSocket);
        connections.clear();
    }

    // Cierra un socket sin interrumpir la liberación de otros recursos.
    private static void closeSocket(Socket connection) {
        try {
            connection.close();
        } catch (IOException ignored) { }
    }
}