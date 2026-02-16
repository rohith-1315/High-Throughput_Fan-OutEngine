package com.fanout.distribution.sink;

import com.fanout.core.model.Record;
import com.fanout.core.model.SinkResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadLocalRandom;

public class MessageQueueSink implements Sink {

    private static final Logger log = LoggerFactory.getLogger(MessageQueueSink.class);

    private final String endpoint;
    private final double errorRate;
    private final int minLatencyMs;
    private final int maxLatencyMs;
    private final Executor executor;
    private volatile boolean closed = false;

    public MessageQueueSink(String endpoint, double errorRate, int minLatencyMs, int maxLatencyMs, Executor executor) {
        this.endpoint = endpoint;
        this.errorRate = errorRate;
        this.minLatencyMs = minLatencyMs;
        this.maxLatencyMs = maxLatencyMs;
        this.executor = executor;
        log.info("MessageQueueSink initialized: endpoint={}, errorRate={}, latency={}-{}ms",
                endpoint, errorRate, minLatencyMs, maxLatencyMs);
    }

    @Override
    public CompletableFuture<SinkResult> send(byte[] data, Record original) {
        if (closed) {
            return CompletableFuture.completedFuture(
                    SinkResult.failure(getSinkType(), "Sink is closed", null));
        }

        return CompletableFuture.supplyAsync(() -> {
            long start = System.nanoTime();
            try {

                int latency = ThreadLocalRandom.current().nextInt(minLatencyMs, maxLatencyMs + 1);
                Thread.sleep(latency);

                long elapsed = (System.nanoTime() - start) / 1_000_000;

                if (ThreadLocalRandom.current().nextDouble() < errorRate) {
                    return SinkResult.retryableFailure(getSinkType(),
                            "MQ publish failed — broker timeout at " + endpoint,
                            new RuntimeException("Simulated MQ error"));
                }

                return SinkResult.success(getSinkType(), elapsed);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return SinkResult.failure(getSinkType(), "Interrupted", e);
            }
        }, executor);
    }

    @Override
    public String getSinkType() {
        return "MESSAGE_QUEUE";
    }

    @Override
    public void close() {
        closed = true;
        log.info("MessageQueueSink closed: {}", endpoint);
    }
}
