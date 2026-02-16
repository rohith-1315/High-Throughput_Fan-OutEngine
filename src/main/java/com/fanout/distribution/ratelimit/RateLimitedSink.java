package com.fanout.distribution.ratelimit;

import com.fanout.core.model.Record;
import com.fanout.core.model.SinkResult;
import com.fanout.distribution.sink.Sink;
import com.google.common.util.concurrent.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;

@SuppressWarnings("UnstableApiUsage")
public class RateLimitedSink implements Sink {

    private static final Logger log = LoggerFactory.getLogger(RateLimitedSink.class);

    private final Sink delegate;
    private final RateLimiter rateLimiter;
    private final double permitsPerSecond;

    public RateLimitedSink(Sink delegate, double permitsPerSecond) {
        this.delegate = delegate;
        this.permitsPerSecond = permitsPerSecond;
        this.rateLimiter = RateLimiter.create(permitsPerSecond);
        log.info("RateLimitedSink wrapping {} with {} permits/sec", delegate.getSinkType(), permitsPerSecond);
    }

    @Override
    public CompletableFuture<SinkResult> send(byte[] data, Record original) {

        double waitTime = rateLimiter.acquire();
        if (waitTime > 0.1) {
            log.debug("Rate limiter for {} throttled for {:.2f}s", delegate.getSinkType(), waitTime);
        }
        return delegate.send(data, original);
    }

    @Override
    public String getSinkType() {
        return delegate.getSinkType();
    }

    @Override
    public void close() {
        delegate.close();
        log.info("RateLimitedSink closed for {} (limit: {} permits/sec)", delegate.getSinkType(), permitsPerSecond);
    }

    public double getPermitsPerSecond() {
        return permitsPerSecond;
    }

    public Sink getDelegate() {
        return delegate;
    }
}
