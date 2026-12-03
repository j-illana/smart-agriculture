package smart_agriculture.server.view;

import smart_agriculture.server.config.ServerConfiguration;
import smart_agriculture.server.processing.EventProcessor;
import smart_agriculture.server.service.ServerService;

import javax.swing.*;
import javax.swing.table.DefaultTableModel;
import java.awt.*;
import java.util.List;
import java.util.Locale;

// Implementa la interfaz gráfica para supervisar y controlar el servidor central.
public final class ServerWindow extends JFrame {

    private final ServerService service;

    // Componentes utilizados para mostrar el estado y las estadísticas del servidor.
    private final JLabel status = new JLabel();
    private final JLabel totals = new JLabel();
    private final JLabel counters = new JLabel();

    // Control utilizado para simular la pérdida de una confirmación de entrega.
    private final JButton acknowledgmentControl = new JButton("Omitir próximo ACK");

    // Modelos de las tablas de mediciones procesadas y alertas generadas.
    private final DefaultTableModel eventModel = readOnlyModel("UUID", "Origen", "Enviado por", "Sensor",
            "Temp. °C", "Aire %", "Suelo %", "Procesado UTC");
    private final DefaultTableModel alertModel = readOnlyModel("UUID", "Sensor", "Alerta");

    private List<EventProcessor.Processed> previousEvents = List.of();

    // Inicializa los componentes y la distribución de la interfaz gráfica.
    public ServerWindow(ServerConfiguration configuration, ServerService service) {
        super("Agricultura inteligente · Servidor central");
        this.service = service;

        // Configura las propiedades generales de la ventana.
        setDefaultCloseOperation(EXIT_ON_CLOSE);
        setSize(1000, 580);
        setLocationByPlatform(true);

        // Organiza la información general y las estadísticas del servidor.
        var heading = new JPanel(new GridLayout(0, 1, 0, 4));
        heading.add(new JLabel("Servidor %s  |  %s  |  %s / %s".formatted(configuration.serverId(), configuration.endpoint(),
                configuration.experiment().mode(), configuration.experiment().runId())));
        heading.add(status);
        heading.add(totals);
        heading.add(counters);

        // Configura los controles de recepción y simulación de fallos.
        var controls = new JPanel(new FlowLayout(FlowLayout.LEADING));

        var start = new JButton("Iniciar o restablecer recepción");
        start.addActionListener(event -> service.requestReception(true));

        var stop = new JButton("Detener recepción");
        stop.addActionListener(event -> service.requestReception(false));

        acknowledgmentControl.addActionListener(event -> service.processor().dropNextAcknowledgment());

        controls.add(start);
        controls.add(stop);
        controls.add(acknowledgmentControl);
        heading.add(controls);

        // Inicializa la tabla de mediciones procesadas y configura sus columnas.
        var events = new JTable(eventModel);
        events.setAutoResizeMode(JTable.AUTO_RESIZE_OFF);
        events.getColumnModel().getColumn(0).setPreferredWidth(275);
        events.getColumnModel().getColumn(7).setPreferredWidth(240);

        // Inicializa la tabla de alertas y establece el ancho de sus columnas.
        var alerts = new JTable(alertModel);
        alerts.getColumnModel().getColumn(0).setPreferredWidth(275);
        alerts.getColumnModel().getColumn(2).setPreferredWidth(260);

        // Organiza las mediciones y alertas en pestañas independientes.
        var tabs = new JTabbedPane();
        tabs.addTab("Mediciones procesadas", new JScrollPane(events));
        tabs.addTab("Alertas recientes", new JScrollPane(alerts));

        // Distribuye los componentes dentro de la ventana principal.
        var content = new JPanel(new BorderLayout(0, 12));
        content.setBorder(BorderFactory.createEmptyBorder(12, 12, 12, 12));
        content.add(heading, BorderLayout.PAGE_START);
        content.add(tabs, BorderLayout.CENTER);
        setContentPane(content);

        // Actualiza la interfaz inicialmente y después cada 500 milisegundos.
        refreshDisplay();
        new Timer(500, action -> refreshDisplay()).start();
    }

    // Actualiza la información de la ventana a partir del estado del servidor.
    private void refreshDisplay() {

        // Obtiene el estado de PostgreSQL y las estadísticas del procesador.
        var database = service.databaseStatus();
        var snapshot = service.processor().snapshot();
        var statistics = database.statistics();

        // Muestra el estado de recepción TCP y de la base de datos.
        status.setText("Recepción: %s  |  PostgreSQL: %s".formatted(service.listenerStatus(), database.description()));

        // Muestra los totales almacenados en PostgreSQL, incluyendo los efectos duplicados.
        totals.setText(statistics == null ? "Totales de PostgreSQL todavía no disponibles"
                : "Procesados: %d  |  Únicos: %d  |  Efectos duplicados: %d  |  Alertas: %d"
                .formatted(statistics.processed(), statistics.uniqueEvents(),
                        statistics.processed() - statistics.uniqueEvents(), statistics.alerts()));

        // Formatea la latencia promedio cuando existen mediciones procesadas.
        String latency = Double.isNaN(snapshot.averageLatencyMillis()) ? "—"
                : String.format(Locale.ROOT, "%.1f ms", snapshot.averageLatencyMillis());

        // Actualiza las estadísticas de recepción, duplicados y confirmaciones omitidas.
        counters.setText("Recibidos: %d  |  Duplicados descartados: %d  |  ACK omitidos: %d  |  Latencia media: %s"
                .formatted(snapshot.received(), snapshot.duplicatesSuppressed(), snapshot.acknowledgmentsDropped(), latency));

        // Actualiza el texto del botón según el estado de la simulación de pérdida del ACK.
        acknowledgmentControl.setText(service.processor().isAcknowledgmentDropArmed()
                ? "Omisión de ACK preparada" : "Omitir próximo ACK");

        // Evita reconstruir las tablas cuando los eventos recientes no han cambiado.
        if (previousEvents.equals(snapshot.recentEvents())) {
            return;
        }

        previousEvents = snapshot.recentEvents();
        eventModel.setRowCount(0);
        alertModel.setRowCount(0);

        // Muestra las mediciones procesadas y sus respectivas alertas.
        for (var row : previousEvents) {
            var event = row.event();

            eventModel.addRow(new Object[]{event.eventId(), event.originGatewayId(), row.senderId(), event.sensorId(),
                    formatReading(event.temperature()), formatReading(event.airHumidity()),
                    formatReading(event.soilHumidity()), row.completedAt()});

            // Agrega una fila por cada alerta generada a partir de la medición.
            for (var alert : row.alerts()) {
                alertModel.addRow(new Object[]{event.eventId(), event.sensorId(), alert.description()});
            }
        }
    }

    // Formatea las mediciones con dos cifras decimales.
    private static String formatReading(double reading) {
        return String.format(Locale.ROOT, "%.2f", reading);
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