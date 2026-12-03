package smart_agriculture.gateway.view;

import smart_agriculture.common.model.ExperimentMode;
import smart_agriculture.gateway.config.GatewayConfiguration;
import smart_agriculture.gateway.service.GatewayService;

import javax.swing.*;
import javax.swing.table.DefaultTableModel;
import java.awt.*;
import java.util.Locale;

// Implementa la interfaz gráfica para supervisar y controlar el Gateway.
public final class GatewayWindow extends JFrame {

    private final GatewayService service;

    // Componentes utilizados para mostrar el estado y las estadísticas del Gateway.
    private final JLabel status = new JLabel();
    private final JLabel counters = new JLabel();
    private final JLabel deliveries = new JLabel();

    // Modelos de las tablas de peers y eventos agrícolas.
    private final DefaultTableModel peerModel = readOnlyModel("Peer", "Dirección", "Puerto", "Estado", "Último contacto UTC");
    private final DefaultTableModel eventModel = readOnlyModel("UUID", "Sensor", "Temperatura °C", "Humedad aire %",
            "Humedad suelo %", "Generación UTC", "Estado", "Origen");

    private final JTextArea activity = new JTextArea();
    private GatewayService.Snapshot previousSnapshot;

    // Inicializa los componentes y la distribución de la interfaz gráfica.
    public GatewayWindow(GatewayConfiguration configuration, GatewayService service) {
        super("Agricultura inteligente · Gateway " + configuration.gatewayId());
        this.service = service;

        // Configura las propiedades generales de la ventana.
        setDefaultCloseOperation(EXIT_ON_CLOSE);
        setSize(1000, 590);
        setLocationByPlatform(true);

        // Organiza la información general y las estadísticas del Gateway.
        JPanel heading = new JPanel(new GridLayout(0, 1, 0, 4));
        heading.add(new JLabel("Gateway %s  |  %s  |  %s / %s  |  Sensores: %d".formatted(configuration.gatewayId(),
                configuration.endpoint(), configuration.experiment().mode(), configuration.experiment().runId(), configuration.sensorCount())));
        heading.add(status);
        heading.add(counters);
        heading.add(deliveries);

        // Configura los controles de generación y comunicación con el servidor.
        JPanel controls = new JPanel(new FlowLayout(FlowLayout.LEADING));
        controls.add(button("Iniciar generación", () -> service.setGenerating(true)));
        controls.add(button("Detener generación", () -> service.setGenerating(false)));
        controls.add(button("Desconectar servidor", () -> service.setServerCommunicationEnabled(false)));
        controls.add(button("Restablecer servidor", () -> service.setServerCommunicationEnabled(true)));

        // Los controles de comunicación P2P solo están disponibles en el modo RESILIENT.
        if (configuration.experiment().mode() == ExperimentMode.RESILIENT) {
            controls.add(button("Desconectar peers", () -> service.setPeerCommunicationEnabled(false)));
            controls.add(button("Restablecer peers", () -> service.setPeerCommunicationEnabled(true)));
        }

        heading.add(controls);

        // Inicializa las tablas de peers y eventos agrícolas.
        var peerTable = new JTable(peerModel);
        var eventTable = new JTable(eventModel);

        // Establece el ancho de las columnas y permite el desplazamiento horizontal.
        eventTable.setAutoResizeMode(JTable.AUTO_RESIZE_OFF);
        int[] columnWidths = {275, 62, 108, 113, 115, 240, 205, 60};

        for (int column = 0; column < columnWidths.length; column++) {
            eventTable.getColumnModel().getColumn(column).setPreferredWidth(columnWidths[column]);
        }

        // Impide la modificación manual del registro de actividad.
        activity.setEditable(false);

        // Organiza la información en pestañas independientes.
        var tabs = new JTabbedPane();
        tabs.addTab("Eventos recientes", new JScrollPane(eventTable));
        tabs.addTab("Peers configurados", new JScrollPane(peerTable));
        tabs.addTab("Actividad", new JScrollPane(activity));

        // Distribuye los componentes dentro de la ventana principal.
        JPanel content = new JPanel(new BorderLayout(0, 12));
        content.setBorder(BorderFactory.createEmptyBorder(12, 12, 12, 12));
        content.add(heading, BorderLayout.PAGE_START);
        content.add(tabs, BorderLayout.CENTER);
        setContentPane(content);

        // Actualiza la interfaz inicialmente y después cada 500 milisegundos.
        refreshDisplay();
        new Timer(500, action -> refreshDisplay()).start();
    }

    // Actualiza la información de la ventana a partir del estado del servicio.
    private void refreshDisplay() {
        var snapshot = service.snapshot();

        // Muestra el estado de comunicación y de generación de mediciones.
        status.setText("Servidor: %s  |  Generación: %s".formatted(service.serverStatus(), service.isGenerating() ? "Activa" : "Detenida"));

        // Actualiza las estadísticas de generación y entrega de eventos.
        counters.setText("Originales: %d  |  Pendientes: %d  |  Entregados: %d  |  Máximo observado: %d"
                .formatted(snapshot.generated(), snapshot.pending(), snapshot.delivered(), snapshot.maximumBacklog()));

        // Actualiza las estadísticas de replicación e intentos de entrega.
        deliveries.setText("Réplicas recibidas: %d  |  Confirmaciones de réplica: %d  |  Intentos: %d  |  Reintentos: %d"
                .formatted(snapshot.replicas(), snapshot.replicaReceipts(), snapshot.attempts(), snapshot.retries()));

        // Actualiza la tabla de eventos únicamente cuando existe una nueva captura del estado.
        if (snapshot != previousSnapshot) {
            eventModel.setRowCount(0);

            for (var row : snapshot.events()) {
                var event = row.event();

                eventModel.addRow(new Object[]{event.eventId(), event.sensorId(), formatReading(event.temperature()),
                        formatReading(event.airHumidity()), formatReading(event.soilHumidity()), event.timestamp(),
                        row.state(), event.originGatewayId()});
            }

            previousSnapshot = snapshot;
        }

        // Actualiza la información y disponibilidad de los peers configurados.
        peerModel.setRowCount(0);

        for (var peer : service.peers()) {
            peerModel.addRow(new Object[]{peer.peerId(), peer.host(), peer.port(), peer.status(), peer.lastContact()});
        }

        // Actualiza el registro de actividad cuando su contenido cambia.
        String updatedActivity = String.join("\n", service.activity());

        if (!updatedActivity.equals(activity.getText())) {
            activity.setText(updatedActivity);

            // Desplaza el cursor al final para mostrar los mensajes más recientes.
            activity.setCaretPosition(activity.getDocument().getLength());
        }
    }

    // Formatea las mediciones con dos cifras decimales.
    private static String formatReading(double reading) {
        return String.format(Locale.ROOT, "%.2f", reading);
    }

    // Crea un botón y asocia la acción que se ejecutará al pulsarlo.
    private static JButton button(String label, Runnable action) {
        var button = new JButton(label);
        button.addActionListener(event -> action.run());
        return button;
    }

    // Crea un modelo de tabla que impide la edición manual de sus celdas.
    private static DefaultTableModel readOnlyModel(String... columns) {
        return new DefaultTableModel(columns, 0) {
            @Override
            public boolean isCellEditable(int row, int column) {
                return false;
            }
        };
    }
}