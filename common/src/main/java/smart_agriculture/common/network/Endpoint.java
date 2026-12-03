package smart_agriculture.common.network;

import java.net.InetSocketAddress;

// Representa la dirección de red de un nodo mediante su host y puerto.
public record Endpoint(String host, int port) {

    // Valida que el host no esté vacío y que el puerto se encuentre dentro del rango permitido.
    public Endpoint {
        if (host == null || host.isBlank() || port < 0 || port > 65535) {
            throw new IllegalArgumentException("Dirección o puerto inválido");
        }
    }

    // Construye una dirección utilizada para establecer conexiones mediante sockets.
    public InetSocketAddress socketAddress() {
        return new InetSocketAddress(host, port);
    }

    // Devuelve la dirección de red en formato host:puerto.
    @Override
    public String toString() {
        return "%s:%d".formatted(host, port);
    }
}