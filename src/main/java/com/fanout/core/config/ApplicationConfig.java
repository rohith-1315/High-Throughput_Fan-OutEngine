package com.fanout.core.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public final class ApplicationConfig {

    private static final Logger log = LoggerFactory.getLogger(ApplicationConfig.class);

    private final SourceConfig source;
    private final List<SinkConfig> sinks;
    private final ConcurrencyConfig concurrency;
    private final ResilienceConfig resilience;
    private final ObservabilityConfig observability;
    private final DlqConfig dlq;

    private ApplicationConfig(SourceConfig source, List<SinkConfig> sinks,
                              ConcurrencyConfig concurrency, ResilienceConfig resilience,
                              ObservabilityConfig observability, DlqConfig dlq) {
        this.source = source;
        this.sinks = Collections.unmodifiableList(sinks);
        this.concurrency = concurrency;
        this.resilience = resilience;
        this.observability = observability;
        this.dlq = dlq;
    }

    public static ApplicationConfig load(String filePath) throws IOException {
        log.info("Loading configuration from: {}", filePath);
        try (InputStream input = new FileInputStream(filePath)) {
            return parse(input);
        }
    }

    public static ApplicationConfig loadFromClasspath(String resourceName) {
        log.info("Loading configuration from classpath: {}", resourceName);
        try (InputStream input = ApplicationConfig.class.getClassLoader().getResourceAsStream(resourceName)) {
            if (input == null) {
                throw new IllegalArgumentException("Resource not found: " + resourceName);
            }
            return parse(input);
        } catch (IOException e) {
            throw new RuntimeException("Failed to load configuration from classpath", e);
        }
    }

    @SuppressWarnings("unchecked")
    private static ApplicationConfig parse(InputStream input) {
        Yaml yaml = new Yaml();
        Map<String, Object> root = yaml.load(input);

        SourceConfig source = parseSource((Map<String, Object>) root.get("source"));
        List<SinkConfig> sinks = parseSinks((List<Map<String, Object>>) root.get("sinks"));
        ConcurrencyConfig concurrency = parseConcurrency((Map<String, Object>) root.get("concurrency"));
        ResilienceConfig resilience = parseResilience((Map<String, Object>) root.get("resilience"));
        ObservabilityConfig observability = parseObservability((Map<String, Object>) root.get("observability"));
        DlqConfig dlq = parseDlq((Map<String, Object>) root.get("dlq"));

        ApplicationConfig config = new ApplicationConfig(source, sinks, concurrency, resilience, observability, dlq);
        config.validate();
        log.info("Configuration loaded successfully: {} sinks configured", sinks.size());
        return config;
    }

    @SuppressWarnings("unchecked")
    private static SourceConfig parseSource(Map<String, Object> map) {
        if (map == null) throw new IllegalArgumentException("'source' configuration is required");
        String filePath = (String) map.get("filePath");
        String format = (String) map.get("format");

        List<FixedWidthColumn> columns = new ArrayList<>();
        List<Map<String, Object>> colList = (List<Map<String, Object>>) map.get("fixedWidthColumns");
        if (colList != null) {
            for (Map<String, Object> col : colList) {
                columns.add(new FixedWidthColumn(
                        (String) col.get("name"),
                        ((Number) col.get("start")).intValue(),
                        ((Number) col.get("end")).intValue()
                ));
            }
        }
        return new SourceConfig(filePath, format, columns);
    }

    private static List<SinkConfig> parseSinks(List<Map<String, Object>> list) {
        if (list == null || list.isEmpty()) {
            throw new IllegalArgumentException("At least one sink must be configured");
        }
        List<SinkConfig> sinks = new ArrayList<>();
        for (Map<String, Object> map : list) {
            sinks.add(new SinkConfig(
                    (String) map.get("type"),
                    (String) map.get("endpoint"),
                    ((Number) map.get("rateLimit")).intValue(),
                    (String) map.get("transformFormat"),
                    map.get("errorRate") != null ? ((Number) map.get("errorRate")).doubleValue() : 0.01,
                    map.get("minLatencyMs") != null ? ((Number) map.get("minLatencyMs")).intValue() : 5,
                    map.get("maxLatencyMs") != null ? ((Number) map.get("maxLatencyMs")).intValue() : 50
            ));
        }
        return sinks;
    }

    private static ConcurrencyConfig parseConcurrency(Map<String, Object> map) {
        if (map == null) return new ConcurrencyConfig(true, 10000, 5000);
        boolean virtualThreads = map.get("virtualThreads") != null ? (Boolean) map.get("virtualThreads") : true;
        int queueCapacity = map.get("queueCapacity") != null ? ((Number) map.get("queueCapacity")).intValue() : 10000;
        int offerTimeoutMs = map.get("offerTimeoutMs") != null ? ((Number) map.get("offerTimeoutMs")).intValue() : 5000;
        return new ConcurrencyConfig(virtualThreads, queueCapacity, offerTimeoutMs);
    }

    private static ResilienceConfig parseResilience(Map<String, Object> map) {
        if (map == null) return new ResilienceConfig(3, 100, 2, 5000);
        int maxRetries = map.get("maxRetries") != null ? ((Number) map.get("maxRetries")).intValue() : 3;
        int backoffMs = map.get("retryBackoffMs") != null ? ((Number) map.get("retryBackoffMs")).intValue() : 100;
        int multiplier = map.get("retryBackoffMultiplier") != null ? ((Number) map.get("retryBackoffMultiplier")).intValue() : 2;
        int maxBackoffMs = map.get("maxRetryBackoffMs") != null ? ((Number) map.get("maxRetryBackoffMs")).intValue() : 5000;
        return new ResilienceConfig(maxRetries, backoffMs, multiplier, maxBackoffMs);
    }

    private static ObservabilityConfig parseObservability(Map<String, Object> map) {
        if (map == null) return new ObservabilityConfig(5);
        int interval = map.get("metricsIntervalSeconds") != null ? ((Number) map.get("metricsIntervalSeconds")).intValue() : 5;
        return new ObservabilityConfig(interval);
    }

    private static DlqConfig parseDlq(Map<String, Object> map) {
        if (map == null) return new DlqConfig("dlq/failed-records.jsonl");
        String outputPath = map.get("outputPath") != null ? (String) map.get("outputPath") : "dlq/failed-records.jsonl";
        return new DlqConfig(outputPath);
    }

    private void validate() {
        if (source.filePath() == null || source.filePath().isBlank()) {
            throw new IllegalArgumentException("Source file path must not be blank");
        }
        if (source.format() == null || source.format().isBlank()) {
            throw new IllegalArgumentException("Source format must not be blank");
        }
        for (SinkConfig sink : sinks) {
            if (sink.type() == null || sink.type().isBlank()) {
                throw new IllegalArgumentException("Sink type must not be blank");
            }
            if (sink.rateLimit() <= 0) {
                throw new IllegalArgumentException("Sink rate limit must be positive: " + sink.type());
            }
        }
        if (concurrency.queueCapacity() <= 0) {
            throw new IllegalArgumentException("Queue capacity must be positive");
        }
        if (resilience.maxRetries() < 0) {
            throw new IllegalArgumentException("Max retries must be non-negative");
        }
    }

    public SourceConfig getSource() { return source; }
    public List<SinkConfig> getSinks() { return sinks; }
    public ConcurrencyConfig getConcurrency() { return concurrency; }
    public ResilienceConfig getResilience() { return resilience; }
    public ObservabilityConfig getObservability() { return observability; }
    public DlqConfig getDlq() { return dlq; }

    public record SourceConfig(String filePath, String format, List<FixedWidthColumn> fixedWidthColumns) {}
    public record FixedWidthColumn(String name, int start, int end) {}

    public record SinkConfig(String type, String endpoint, int rateLimit, String transformFormat,
                             double errorRate, int minLatencyMs, int maxLatencyMs) {}

    public record ConcurrencyConfig(boolean virtualThreads, int queueCapacity, int offerTimeoutMs) {}
    public record ResilienceConfig(int maxRetries, int retryBackoffMs, int retryBackoffMultiplier, int maxRetryBackoffMs) {}
    public record ObservabilityConfig(int metricsIntervalSeconds) {}
    public record DlqConfig(String outputPath) {}
}
