package com.fanout.core.orchestrator;

import com.fanout.core.metrics.MetricsCollector;
import com.fanout.core.model.Record;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ConcurrencyTest {

    @Test
    @DisplayName("MetricsCollector should be thread-safe under concurrent updates")
    void metricsCollectorShouldBeThreadSafe() throws InterruptedException {
        MetricsCollector collector = new MetricsCollector();
        collector.registerSink("TEST");

        int threadCount = 100;
        int operationsPerThread = 1000;
        CountDownLatch latch = new CountDownLatch(threadCount);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int t = 0; t < threadCount; t++) {
                executor.submit(() -> {
                    try {
                        for (int i = 0; i < operationsPerThread; i++) {
                            if (i % 10 == 0) {
                                collector.recordFailure("TEST");
                            } else {
                                collector.recordSuccess("TEST");
                            }
                        }
                    } finally {
                        latch.countDown();
                    }
                });
            }

            assertTrue(latch.await(30, TimeUnit.SECONDS));
        }

        long expectedTotal = (long) threadCount * operationsPerThread;
        assertEquals(expectedTotal, collector.getTotalProcessed());
        assertEquals(expectedTotal / 10, collector.getTotalFailure());
        assertEquals(expectedTotal - expectedTotal / 10, collector.getTotalSuccess());
    }

    @Test
    @DisplayName("Record builder should produce immutable records")
    void recordShouldBeImmutable() {
        Record record = Record.builder()
                .id("1")
                .field("key", "value")
                .sourceFormat("CSV")
                .build();

        assertThrows(UnsupportedOperationException.class, () ->
                record.getFields().put("newKey", "newValue"));
    }

    @Test
    @DisplayName("Virtual Threads should handle concurrent record creation")
    void virtualThreadsShouldHandleConcurrentRecordCreation() throws InterruptedException {
        int threadCount = 1000;
        List<Record> records = new CopyOnWriteArrayList<>();
        CountDownLatch latch = new CountDownLatch(threadCount);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < threadCount; i++) {
                final int id = i;
                executor.submit(() -> {
                    try {
                        Record record = Record.builder()
                                .id(String.valueOf(id))
                                .field("data", "value_" + id)
                                .sourceFormat("CSV")
                                .build();
                        records.add(record);
                    } finally {
                        latch.countDown();
                    }
                });
            }

            assertTrue(latch.await(30, TimeUnit.SECONDS));
        }

        assertEquals(threadCount, records.size());
        long uniqueIds = records.stream().map(Record::getId).distinct().count();
        assertEquals(threadCount, uniqueIds, "All records should have unique IDs");
    }
}
