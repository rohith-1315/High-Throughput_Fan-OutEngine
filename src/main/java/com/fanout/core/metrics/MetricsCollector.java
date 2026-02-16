package com.fanout.core.metrics;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class MetricsCollector {

    private final AtomicLong totalIngested = new AtomicLong(0);
    private final AtomicLong totalProcessed = new AtomicLong(0);
    private final AtomicLong totalSuccess = new AtomicLong(0);
    private final AtomicLong totalFailure = new AtomicLong(0);
    private final AtomicLong totalDlq = new AtomicLong(0);

    private final Map<String, AtomicLong> sinkProcessed = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> sinkSuccess = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> sinkFailure = new ConcurrentHashMap<>();

    public void recordIngested() {
        totalIngested.incrementAndGet();
    }

    public void registerSink(String sinkType) {
        sinkProcessed.putIfAbsent(sinkType, new AtomicLong(0));
        sinkSuccess.putIfAbsent(sinkType, new AtomicLong(0));
        sinkFailure.putIfAbsent(sinkType, new AtomicLong(0));
    }

    public void recordSuccess(String sinkType) {
        totalProcessed.incrementAndGet();
        totalSuccess.incrementAndGet();
        getCounter(sinkProcessed, sinkType).incrementAndGet();
        getCounter(sinkSuccess, sinkType).incrementAndGet();
    }

    public void recordFailure(String sinkType) {
        totalProcessed.incrementAndGet();
        totalFailure.incrementAndGet();
        getCounter(sinkProcessed, sinkType).incrementAndGet();
        getCounter(sinkFailure, sinkType).incrementAndGet();
    }

    public void recordDlq() {
        totalDlq.incrementAndGet();
    }

    public long getTotalIngested() { return totalIngested.get(); }
    public long getTotalProcessed() { return totalProcessed.get(); }
    public long getTotalSuccess() { return totalSuccess.get(); }
    public long getTotalFailure() { return totalFailure.get(); }
    public long getTotalDlq() { return totalDlq.get(); }

    public long getSinkProcessed(String sinkType) {
        return getCounter(sinkProcessed, sinkType).get();
    }

    public long getSinkSuccess(String sinkType) {
        return getCounter(sinkSuccess, sinkType).get();
    }

    public long getSinkFailure(String sinkType) {
        return getCounter(sinkFailure, sinkType).get();
    }

    public Map<String, AtomicLong> getAllSinkSuccess() {
        return sinkSuccess;
    }

    public Map<String, AtomicLong> getAllSinkFailure() {
        return sinkFailure;
    }

    public Map<String, AtomicLong> getAllSinkProcessed() {
        return sinkProcessed;
    }

    private AtomicLong getCounter(Map<String, AtomicLong> map, String key) {
        return map.computeIfAbsent(key, k -> new AtomicLong(0));
    }

    public MetricsSnapshot snapshot() {
        return new MetricsSnapshot(
                totalIngested.get(),
                totalProcessed.get(),
                totalSuccess.get(),
                totalFailure.get(),
                totalDlq.get(),
                Map.copyOf(sinkSuccess),
                Map.copyOf(sinkFailure),
                Map.copyOf(sinkProcessed)
        );
    }

    public record MetricsSnapshot(
            long totalIngested,
            long totalProcessed,
            long totalSuccess,
            long totalFailure,
            long totalDlq,
            Map<String, AtomicLong> sinkSuccess,
            Map<String, AtomicLong> sinkFailure,
            Map<String, AtomicLong> sinkProcessed
    ) {}
}
