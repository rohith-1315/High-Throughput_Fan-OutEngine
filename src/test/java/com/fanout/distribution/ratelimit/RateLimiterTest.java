package com.fanout.distribution.ratelimit;

import com.fanout.core.model.Record;
import com.fanout.core.model.SinkResult;
import com.fanout.distribution.sink.Sink;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class RateLimiterTest {

    @Test
    @DisplayName("RateLimitedSink should throttle send operations to configured rate")
    void rateLimiterShouldThrottleRequests() {
        AtomicInteger callCount = new AtomicInteger(0);
        Sink mockSink = new Sink() {
            @Override
            public CompletableFuture<SinkResult> send(byte[] data, Record original) {
                callCount.incrementAndGet();
                return CompletableFuture.completedFuture(SinkResult.success("TEST", 1));
            }

            @Override
            public String getSinkType() { return "TEST"; }

            @Override
            public void close() {}
        };

        RateLimitedSink rateLimitedSink = new RateLimitedSink(mockSink, 10);
        Record record = Record.builder().id("1").sourceFormat("CSV").build();
        byte[] data = new byte[]{1, 2, 3};

        Instant start = Instant.now();

        for (int i = 0; i < 15; i++) {
            rateLimitedSink.send(data, record).join();
        }

        Instant end = Instant.now();
        Duration elapsed = Duration.between(start, end);

        assertEquals(15, callCount.get());

        assertTrue(elapsed.toMillis() >= 900, "Should be throttled: elapsed=" + elapsed.toMillis() + "ms");
    }

    @Test
    @DisplayName("RateLimitedSink should delegate to underlying sink")
    void rateLimiterShouldDelegateToUnderlyingSink() {
        Sink mockSink = new Sink() {
            @Override
            public CompletableFuture<SinkResult> send(byte[] data, Record original) {
                return CompletableFuture.completedFuture(SinkResult.success("DELEGATE_TEST", 5));
            }

            @Override
            public String getSinkType() { return "DELEGATE_TEST"; }

            @Override
            public void close() {}
        };

        RateLimitedSink rateLimitedSink = new RateLimitedSink(mockSink, 1000);
        Record record = Record.builder().id("1").sourceFormat("CSV").build();

        SinkResult result = rateLimitedSink.send(new byte[]{}, record).join();

        assertTrue(result.isSuccess());
        assertEquals("DELEGATE_TEST", result.getSinkType());
        assertEquals("DELEGATE_TEST", rateLimitedSink.getSinkType());
    }

    @Test
    @DisplayName("RateLimitedSink should report correct permits per second")
    void rateLimiterShouldReportPermitsPerSecond() {
        Sink mockSink = new Sink() {
            @Override
            public CompletableFuture<SinkResult> send(byte[] data, Record original) {
                return CompletableFuture.completedFuture(SinkResult.success("TEST", 1));
            }
            @Override
            public String getSinkType() { return "TEST"; }
            @Override
            public void close() {}
        };

        RateLimitedSink rateLimitedSink = new RateLimitedSink(mockSink, 42.5);
        assertEquals(42.5, rateLimitedSink.getPermitsPerSecond());
    }
}
