package com.fanout.resilience.retry;

import com.fanout.core.model.Record;
import com.fanout.core.model.SinkResult;
import com.fanout.distribution.sink.Sink;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class RetryHandlerTest {

    private RetryHandler retryHandler;
    private Record sampleRecord;

    @BeforeEach
    void setUp() {
        retryHandler = new RetryHandler(3, 50, 2, 5000);
        sampleRecord = Record.builder()
                .id("test-1")
                .field("name", "Test")
                .sourceFormat("CSV")
                .build();
    }

    @Test
    @DisplayName("Should succeed on first attempt without retries")
    void shouldSucceedOnFirstAttempt() {
        Sink successSink = createMockSink(0);

        RetryHandler.RetryResult result = retryHandler.executeWithRetry(
                successSink, new byte[]{}, sampleRecord).join();

        assertTrue(result.successful());
        assertEquals(0, result.attemptsMade());
        assertTrue(result.sinkResult().isSuccess());
    }

    @Test
    @DisplayName("Should retry on retryable failure and eventually succeed")
    void shouldRetryAndSucceed() {
        Sink failThenSucceedSink = createMockSink(2);

        RetryHandler.RetryResult result = retryHandler.executeWithRetry(
                failThenSucceedSink, new byte[]{}, sampleRecord).join();

        assertTrue(result.successful());
        assertEquals(2, result.attemptsMade());
    }

    @Test
    @DisplayName("Should fail after max retries exceeded")
    void shouldFailAfterMaxRetries() {
        Sink alwaysFailSink = createMockSink(10);

        RetryHandler.RetryResult result = retryHandler.executeWithRetry(
                alwaysFailSink, new byte[]{}, sampleRecord).join();

        assertFalse(result.successful());
        assertEquals(3, result.attemptsMade());
    }

    @Test
    @DisplayName("Should not retry non-retryable failures")
    void shouldNotRetryNonRetryableFailures() {
        AtomicInteger callCount = new AtomicInteger(0);
        Sink nonRetryableSink = new Sink() {
            @Override
            public CompletableFuture<SinkResult> send(byte[] data, Record original) {
                callCount.incrementAndGet();
                return CompletableFuture.completedFuture(
                        SinkResult.failure("TEST", "Non-retryable error", new RuntimeException("Fatal")));
            }
            @Override
            public String getSinkType() { return "TEST"; }
            @Override
            public void close() {}
        };

        RetryHandler.RetryResult result = retryHandler.executeWithRetry(
                nonRetryableSink, new byte[]{}, sampleRecord).join();

        assertFalse(result.successful());
        assertEquals(1, callCount.get());
    }

    @Test
    @DisplayName("Should handle exceptions during send gracefully")
    void shouldHandleExceptions() {
        Sink exceptionSink = new Sink() {
            @Override
            public CompletableFuture<SinkResult> send(byte[] data, Record original) {
                return CompletableFuture.failedFuture(new RuntimeException("Connection refused"));
            }
            @Override
            public String getSinkType() { return "TEST"; }
            @Override
            public void close() {}
        };

        RetryHandler.RetryResult result = retryHandler.executeWithRetry(
                exceptionSink, new byte[]{}, sampleRecord).join();

        assertFalse(result.successful());
    }

    @Test
    @DisplayName("Should apply exponential backoff between retries")
    void shouldApplyExponentialBackoff() {
        Sink failTwiceSink = createMockSink(2);

        long start = System.currentTimeMillis();
        retryHandler.executeWithRetry(failTwiceSink, new byte[]{}, sampleRecord).join();
        long elapsed = System.currentTimeMillis() - start;

        assertTrue(elapsed >= 100, "Should have backoff delay, elapsed=" + elapsed + "ms");
    }

    private Sink createMockSink(int failuresBeforeSuccess) {
        AtomicInteger callCount = new AtomicInteger(0);
        return new Sink() {
            @Override
            public CompletableFuture<SinkResult> send(byte[] data, Record original) {
                int attempt = callCount.incrementAndGet();
                if (attempt <= failuresBeforeSuccess) {
                    return CompletableFuture.completedFuture(
                            SinkResult.retryableFailure("TEST", "Simulated failure #" + attempt,
                                    new RuntimeException("Retryable")));
                }
                return CompletableFuture.completedFuture(SinkResult.success("TEST", 5));
            }
            @Override
            public String getSinkType() { return "TEST"; }
            @Override
            public void close() {}
        };
    }
}
