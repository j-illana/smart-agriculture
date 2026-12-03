package smart_agriculture.server;

import com.formdev.flatlaf.FlatDarkLaf;
import smart_agriculture.common.config.Settings;
import smart_agriculture.server.config.ServerConfiguration;
import smart_agriculture.server.persistence.PostgresEventRepository;
import smart_agriculture.server.service.ServerService;
import smart_agriculture.server.view.ServerWindow;
import org.slf4j.LoggerFactory;

import javax.swing.SwingUtilities;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

// Punto de entrada de la aplicación del servidor central.
public final class ServerApplication {

    // Evita la creación de instancias de esta clase.
    private ServerApplication() { }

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
            Settings settings = Settings.load(Path.of(arguments[0]));
            ServerConfiguration configuration = ServerConfiguration.from(settings);

            // Inicializa el servicio del servidor y el repositorio de PostgreSQL.
            var service = new ServerService(configuration, PostgresEventRepository.from(settings));

            // Registra una tarea de cierre para liberar los recursos al finalizar la JVM.
            Runtime.getRuntime().addShutdownHook(new Thread(service::close, "server-shutdown"));

            // Inicia la recepción TCP y las tareas de supervisión del servidor.
            service.start();

            if (arguments.length == 2) {

                // Mantiene la aplicación en ejecución sin mostrar la interfaz gráfica.
                new CountDownLatch(1).await();

            } else {

                // Inicializa la interfaz gráfica en el hilo de eventos de Swing.
                SwingUtilities.invokeLater(() -> {
                    FlatDarkLaf.setup();
                    new ServerWindow(configuration, service).setVisible(true);
                });
            }

        } catch (Exception exception) {

            // Registra el error y termina la aplicación si no puede iniciarse.
            LoggerFactory.getLogger(ServerApplication.class).error("No se pudo iniciar el servidor: {}", exception.getMessage());
            System.exit(1);
        }
    }

    // Muestra los argumentos admitidos para ejecutar el servidor.
    private static void printUsage() {
        System.out.println("Uso: java -jar server-1.0.0-app.jar <configuración.properties> [--headless]");
    }
}