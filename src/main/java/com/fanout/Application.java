package com.fanout;

import com.fanout.core.config.ApplicationConfig;
import com.fanout.core.orchestrator.FanOutOrchestrator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

public class Application {

    private static final Logger log = LoggerFactory.getLogger(Application.class);
    private static volatile FanOutOrchestrator orchestrator;

    public static void main(String[] args) {
        long startTime = System.currentTimeMillis();
        System.out.println("""
                ╔══════════════════════════════════════════════╗
                ║   Data Fan-Out Engine                        ║
                ╚══════════════════════════════════════════════╝
                """);

        try {

            String configFile = args.length > 0 ? args[0] : null;
            String inputFile = args.length > 1 ? args[1] : null;

            ApplicationConfig config;
            if (configFile != null) {
                log.info("Loading configuration from file: {}", configFile);
                config = ApplicationConfig.load(configFile);
            } else {
                log.info("Loading default configuration from classpath");
                config = ApplicationConfig.loadFromClasspath("application.yaml");
            }

            orchestrator = new FanOutOrchestrator(config);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("\n[SHUTDOWN] Graceful shutdown initiated...");
                if (orchestrator != null) {
                    orchestrator.requestShutdown();
                    orchestrator.close();
                }
                System.out.println("[SHUTDOWN] Shutdown complete.");
            }, "shutdown-hook"));

            log.info("Starting fan-out processing...");
            orchestrator.start(inputFile);

            long elapsed = System.currentTimeMillis() - startTime;
            System.out.printf("%n[COMPLETE] Processing finished in %,.1f seconds%n", elapsed / 1000.0);
            System.out.printf("[COMPLETE] Total records ingested: %,d%n", orchestrator.getRecordsIngested());

            orchestrator.close();
            orchestrator = null;

        } catch (IllegalArgumentException e) {
            System.err.println("[ERROR] Configuration error: " + e.getMessage());
            printUsage();
            System.exit(1);
        } catch (IOException e) {
            System.err.println("[ERROR] I/O error: " + e.getMessage());
            log.error("I/O error during processing", e);
            System.exit(2);
        } catch (Exception e) {
            System.err.println("[ERROR] Unexpected error: " + e.getMessage());
            log.error("Unexpected error", e);
            System.exit(3);
        }
    }

    private static void printUsage() {
        System.out.println("""

                Usage: java -Xmx512m -XX:+UseZGC -jar data-fanout-engine.jar [configFile] [inputFile]

                Arguments:
                  configFile  - Path to YAML configuration file
                  inputFile   - Path to input data file
                """);
    }
}
