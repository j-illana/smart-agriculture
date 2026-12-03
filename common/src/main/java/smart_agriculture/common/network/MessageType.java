package smart_agriculture.common.network;

// Define los tipos de mensajes utilizados en la comunicación entre nodos.
public enum MessageType {

    EVENT,         // Envío de un evento agrícola al servidor central.
    ACK,           // Confirmación de procesamiento de un evento.
    REPLICATE,     // Envío de una copia de un evento a otro Gateway.
    REPLICA_ACK,   // Confirmación de almacenamiento de una réplica.
    DELIVERED,     // Aviso de que un evento fue entregado al servidor.
    DELIVERED_ACK, // Confirmación de recepción del aviso de entrega.
    PING,          // Solicitud para comprobar la disponibilidad de un nodo.
    PONG,          // Respuesta a una solicitud PING.
    ERROR          // Notificación de un error durante la comunicación.
}