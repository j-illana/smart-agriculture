package smart_agriculture.gateway;

import com.formdev.flatlaf.FlatDarkLaf;
import smart_agriculture.common.config.Settings;
import smart_agriculture.gateway.config.GatewayConfiguration;
import smart_agriculture.gateway.service.GatewayService;
import smart_agriculture.gateway.view.GatewayWindow;
import org.slf4j.LoggerFactory;

import javax.swing.SwingUtilities;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

// Punto de entrada de la aplicación Gateway.
public final class GatewayApplication {

    // Evita la creación de instancias de esta clase.
    private GatewayApplication() { }

    public static void main(String[] arguments) {

        // Muestra las instrucciones de uso cuando se solicita ayuda.
        if (arguments.length == 1 && arguments[0].equals("--help")) {
            printUsage();
            return;
        }

        // Valida los argumentos necesarios para iniciar la aplicación.
        if (arguments.length == 0 || arguments.length > 2 || (arguments.length == 2 && !arguments[1].equals("--headless"))) {
            printUsage();
            System.exit(2);
            return;
        }

        try {
            // Carga la configuración desde el archivo de propiedades indicado.
            var configuration = GatewayConfiguration.from(Settings.load(Path.of(arguments[0])));

            // Inicializa el servicio encargado del funcionamiento del Gateway.
            var service = new GatewayService(configuration);

            // Registra una tarea de cierre para liberar los recursos al finalizar la JVM.
            Runtime.getRuntime().addShutdownHook(new Thread(service::close, "gateway-shutdown"));

            service.start();

            if (arguments.length == 2) {

                // Mantiene la aplicación en ejecución sin mostrar la interfaz gráfica.
                new CountDownLatch(1).await();

            } else {

                // Inicializa la interfaz gráfica en el hilo de eventos de Swing.
                SwingUtilities.invokeLater(() -> {
                    FlatDarkLaf.setup();
                    new GatewayWindow(configuration, service).setVisible(true);
                });
            }

        } catch (Exception exception) {

            // Registra el error y termina la aplicación si no puede iniciarse.
            LoggerFactory.getLogger(GatewayApplication.class).error("No se pudo iniciar el Gateway: {}", exception.getMessage());
            System.exit(1);
        }
    }

    // Muestra los argumentos admitidos para ejecutar el Gateway.
    private static void printUsage() {
        System.out.println("Uso: java -jar gateway-1.0.0-app.jar <configuración.properties> [--headless]");
    }
}