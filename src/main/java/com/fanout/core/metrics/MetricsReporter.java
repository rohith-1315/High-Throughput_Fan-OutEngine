package com.fanout.core.metrics;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class MetricsReporter implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(MetricsReporter.class);

    private final MetricsCollector collector;
    private final int intervalSeconds;
    private final ScheduledExecutorService scheduler;

    private long previousTotalIngested = 0;
    private long previousTotalProcessed = 0;
    private final Map<String, Long> previousSinkProcessed = new java.util.concurrent.ConcurrentHashMap<>();

    public MetricsReporter(MetricsCollector collector, int intervalSeconds) {
        this.collector = collector;
        this.intervalSeconds = intervalSeconds;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "metrics-reporter");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        log.info("MetricsReporter starting with {}s interval", intervalSeconds);
        scheduler.scheduleAtFixedRate(this::report, intervalSeconds, intervalSeconds, TimeUnit.SECONDS);
    }

    private void report() {
        try {
            MetricsCollector.MetricsSnapshot snapshot = collector.snapshot();

            long currentIngested = snapshot.totalIngested();
            long ingestThroughput = (currentIngested - previousTotalIngested) / intervalSeconds;
            previousTotalIngested = currentIngested;

            long currentTotal = snapshot.totalProcessed();
            long sinkThroughput = (currentTotal - previousTotalProcessed) / intervalSeconds;
            previousTotalProcessed = currentTotal;

            StringBuilder sb = new StringBuilder();
            sb.append("\n╔══════════════════════════════════════════════════════════════╗\n");
            sb.append(String.format("║ [SOURCE]  Ingested: %,d | Throughput: %,d rec/s            ║%n",
                    currentIngested, ingestThroughput));
            sb.append(String.format("║ [SINKS]   Sent: %,d | Sink Throughput: %,d rec/s           ║%n",
                    currentTotal, sinkThroughput));
            sb.append(String.format("║ [TOTALS]  Success: %,d | Failure: %,d | DLQ: %,d           ║%n",
                    snapshot.totalSuccess(), snapshot.totalFailure(), snapshot.totalDlq()));
            sb.append("╠══════════════════════════════════════════════════════════════╣\n");

            for (Map.Entry<String, AtomicLong> entry : snapshot.sinkProcessed().entrySet()) {
                String sinkType = entry.getKey();
                long sinkTotal = entry.getValue().get();
                long sinkSuccess = snapshot.sinkSuccess().getOrDefault(sinkType, new AtomicLong(0)).get();
                long sinkFailure = snapshot.sinkFailure().getOrDefault(sinkType, new AtomicLong(0)).get();

                long prevSink = previousSinkProcessed.getOrDefault(sinkType, 0L);
                long sinkRate = (sinkTotal - prevSink) / intervalSeconds;
                previousSinkProcessed.put(sinkType, sinkTotal);

                sb.append(String.format("║ [%-14s] Success: %,8d | Failure: %,6d | Rate: %,6d rec/s ║%n",
                        sinkType, sinkSuccess, sinkFailure, sinkRate));
            }

            sb.append("╚══════════════════════════════════════════════════════════════╝");

            System.out.println(sb);
        } catch (Exception e) {
            log.error("Error reporting metrics: {}", e.getMessage(), e);
        }
    }

    public void reportFinal() {
        System.out.println("\n========== FINAL METRICS REPORT ==========");
        MetricsCollector.MetricsSnapshot snapshot = collector.snapshot();

        System.out.printf("[FINAL] Source Records Ingested: %,d%n", snapshot.totalIngested());
        System.out.printf("[FINAL] Total Sink Sends:       %,d%n", snapshot.totalProcessed());
        System.out.printf("[FINAL] Total Success:          %,d%n", snapshot.totalSuccess());
        System.out.printf("[FINAL] Total Failure:          %,d%n", snapshot.totalFailure());
        System.out.printf("[FINAL] Total DLQ:              %,d%n", snapshot.totalDlq());

        for (Map.Entry<String, AtomicLong> entry : snapshot.sinkProcessed().entrySet()) {
            String sinkType = entry.getKey();
            long sinkSuccess = snapshot.sinkSuccess().getOrDefault(sinkType, new AtomicLong(0)).get();
            long sinkFailure = snapshot.sinkFailure().getOrDefault(sinkType, new AtomicLong(0)).get();

            System.out.printf("[FINAL] %-14s Success: %,d | Failure: %,d%n",
                    sinkType, sinkSuccess, sinkFailure);
        }
        System.out.println("==========================================\n");
    }

    @Override
    public void close() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("MetricsReporter stopped");
    }
}
