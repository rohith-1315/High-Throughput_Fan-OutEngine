package com.fanout.resilience.retry;

import com.fanout.core.model.Record;
import com.fanout.core.model.SinkResult;
import com.fanout.distribution.sink.Sink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class RetryHandler {

    private static final Logger log = LoggerFactory.getLogger(RetryHandler.class);

    private final int maxRetries;
    private final long initialBackoffMs;
    private final int backoffMultiplier;
    private final long maxBackoffMs;

    public RetryHandler(int maxRetries, long initialBackoffMs, int backoffMultiplier, long maxBackoffMs) {
        this.maxRetries = maxRetries;
        this.initialBackoffMs = initialBackoffMs;
        this.backoffMultiplier = backoffMultiplier;
        this.maxBackoffMs = maxBackoffMs;
        log.info("RetryHandler initialized: maxRetries={}, initialBackoff={}ms, multiplier={}, maxBackoff={}ms",
                maxRetries, initialBackoffMs, backoffMultiplier, maxBackoffMs);
    }

    public CompletableFuture<RetryResult> executeWithRetry(Sink sink, byte[] data, Record original) {
        return attemptSend(sink, data, original, 0);
    }

    private CompletableFuture<RetryResult> attemptSend(Sink sink, byte[] data, Record original, int attempt) {
        return sink.send(data, original)
                .thenCompose(result -> {
                    if (result.isSuccess()) {
                        return CompletableFuture.completedFuture(
                                new RetryResult(result, attempt, true));
                    }

                    if (result.isRetryable() && attempt < maxRetries) {
                        long backoff = calculateBackoff(attempt);
                        log.debug("Retry {}/{} for record {} on {} — backoff {}ms",
                                attempt + 1, maxRetries, original.getId(), sink.getSinkType(), backoff);

                        return CompletableFuture.supplyAsync(() -> null,
                                        CompletableFuture.delayedExecutor(backoff, TimeUnit.MILLISECONDS))
                                .thenCompose(ignored -> attemptSend(sink, data, original, attempt + 1));
                    }

                    if (attempt >= maxRetries) {
                        log.warn("Max retries ({}) exceeded for record {} on {}",
                                maxRetries, original.getId(), sink.getSinkType());
                    }
                    return CompletableFuture.completedFuture(
                            new RetryResult(result, attempt, false));
                })
                .exceptionally(throwable -> {
                    log.error("Unexpected error during retry for record {} on {}: {}",
                            original.getId(), sink.getSinkType(), throwable.getMessage());
                    SinkResult failureResult = SinkResult.failure(sink.getSinkType(),
                            "Unexpected error: " + throwable.getMessage(), throwable);
                    return new RetryResult(failureResult, attempt, false);
                });
    }

    private long calculateBackoff(int attempt) {
        long backoff = initialBackoffMs * (long) Math.pow(backoffMultiplier, attempt);
        return Math.min(backoff, maxBackoffMs);
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public record RetryResult(SinkResult sinkResult, int attemptsMade, boolean successful) {}
}
