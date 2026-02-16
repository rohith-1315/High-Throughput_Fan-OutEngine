package com.fanout.core.orchestrator;

import com.fanout.core.config.ApplicationConfig;
import com.fanout.core.metrics.MetricsCollector;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class OrchestratorIntegrationTest {

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("Orchestrator should process CSV file through all sinks end-to-end")
    void shouldProcessCsvFileEndToEnd() throws Exception {

        Path csvFile = tempDir.resolve("test.csv");
        StringBuilder sb = new StringBuilder("id,name,email,value\n");
        for (int i = 1; i <= 100; i++) {
            sb.append(i).append(",User").append(i).append(",user").append(i).append("@test.com,").append(i * 10).append("\n");
        }
        Files.writeString(csvFile, sb.toString());

        Path configFile = tempDir.resolve("test-config.yaml");
        String configYaml = """
                source:
                  filePath: "%s"
                  format: "CSV"
                sinks:
                  - type: "REST_API"
                    endpoint: "http://localhost:8080/api"
                    rateLimit: 1000
                    transformFormat: "JSON"
                    errorRate: 0.0
                    minLatencyMs: 1
                    maxLatencyMs: 2
                  - type: "GRPC"
                    endpoint: "localhost:9090"
                    rateLimit: 1000
                    transformFormat: "PROTOBUF"
                    errorRate: 0.0
                    minLatencyMs: 1
                    maxLatencyMs: 2
                concurrency:
                  virtualThreads: true
                  queueCapacity: 1000
                  offerTimeoutMs: 5000
                resilience:
                  maxRetries: 3
                  retryBackoffMs: 10
                  retryBackoffMultiplier: 2
                  maxRetryBackoffMs: 100
                observability:
                  metricsIntervalSeconds: 60
                dlq:
                  outputPath: "%s"
                """.formatted(
                csvFile.toString().replace("\\", "/"),
                tempDir.resolve("dlq/failed.jsonl").toString().replace("\\", "/")
        );
        Files.writeString(configFile, configYaml);

        ApplicationConfig config = ApplicationConfig.load(configFile.toString());

        try (FanOutOrchestrator orchestrator = new FanOutOrchestrator(config)) {
            orchestrator.start(csvFile.toString());

            assertEquals(100, orchestrator.getRecordsIngested());

            MetricsCollector metrics = orchestrator.getMetricsCollector();
            long totalProcessed = metrics.getTotalProcessed();
            assertEquals(200, totalProcessed, "Expected 200 total (100 records × 2 sinks)");
            assertEquals(200, metrics.getTotalSuccess(), "All should succeed with 0% error rate");
            assertEquals(0, metrics.getTotalFailure());
        }
    }

    @Test
    @DisplayName("Orchestrator should handle errors and write to DLQ")
    void shouldHandleErrorsAndWriteToDlq() throws Exception {
        Path csvFile = tempDir.resolve("test-errors.csv");
        StringBuilder sb = new StringBuilder("id,name\n");
        for (int i = 1; i <= 50; i++) {
            sb.append(i).append(",User").append(i).append("\n");
        }
        Files.writeString(csvFile, sb.toString());

        Path configFile = tempDir.resolve("test-error-config.yaml");
        String configYaml = """
                source:
                  filePath: "%s"
                  format: "CSV"
                sinks:
                  - type: "REST_API"
                    endpoint: "http://localhost:8080/api"
                    rateLimit: 1000
                    transformFormat: "JSON"
                    errorRate: 1.0
                    minLatencyMs: 1
                    maxLatencyMs: 2
                concurrency:
                  virtualThreads: true
                  queueCapacity: 1000
                  offerTimeoutMs: 5000
                resilience:
                  maxRetries: 1
                  retryBackoffMs: 10
                  retryBackoffMultiplier: 2
                  maxRetryBackoffMs: 50
                observability:
                  metricsIntervalSeconds: 60
                dlq:
                  outputPath: "%s"
                """.formatted(
                csvFile.toString().replace("\\", "/"),
                tempDir.resolve("dlq/failed.jsonl").toString().replace("\\", "/")
        );
        Files.writeString(configFile, configYaml);

        ApplicationConfig config = ApplicationConfig.load(configFile.toString());

        try (FanOutOrchestrator orchestrator = new FanOutOrchestrator(config)) {
            orchestrator.start(csvFile.toString());

            MetricsCollector metrics = orchestrator.getMetricsCollector();
            assertEquals(50, metrics.getTotalFailure(), "All 50 records should fail");
            assertTrue(metrics.getTotalDlq() > 0, "Some records should be in DLQ");
        }

        Path dlqFile = tempDir.resolve("dlq/failed.jsonl");
        assertTrue(Files.exists(dlqFile), "DLQ file should exist");
        long dlqLines = Files.lines(dlqFile).count();
        assertTrue(dlqLines > 0, "DLQ should contain failed records");
    }
}
