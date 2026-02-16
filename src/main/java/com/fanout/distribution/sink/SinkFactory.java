package com.fanout.distribution.sink;

import com.fanout.core.config.ApplicationConfig.SinkConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executor;

public final class SinkFactory {

    private static final Logger log = LoggerFactory.getLogger(SinkFactory.class);

    private SinkFactory() {}

    public static Sink createSink(SinkConfig config, Executor executor) {
        log.info("Creating sink: type={}, endpoint={}", config.type(), config.endpoint());
        return switch (config.type().toUpperCase()) {
            case "REST_API" -> new RestApiSink(
                    config.endpoint(), config.errorRate(), config.minLatencyMs(), config.maxLatencyMs(), executor);
            case "GRPC" -> new GrpcSink(
                    config.endpoint(), config.errorRate(), config.minLatencyMs(), config.maxLatencyMs(), executor);
            case "MESSAGE_QUEUE" -> new MessageQueueSink(
                    config.endpoint(), config.errorRate(), config.minLatencyMs(), config.maxLatencyMs(), executor);
            case "WIDE_COLUMN_DB" -> new WideColumnDbSink(
                    config.endpoint(), config.errorRate(), config.minLatencyMs(), config.maxLatencyMs(), executor);
            default -> throw new IllegalArgumentException("Unknown sink type: " + config.type());
        };
    }
}
