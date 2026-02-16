package com.fanout.core.orchestrator;

import com.fanout.core.model.Record;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class BackpressureTest {

    @Test
    @DisplayName("Bounded queue should apply backpressure when full")
    void boundedQueueShouldApplyBackpressure() throws InterruptedException {
        int capacity = 10;
        BlockingQueue<Record> queue = new LinkedBlockingQueue<>(capacity);

        for (int i = 0; i < capacity; i++) {
            boolean offered = queue.offer(
                    Record.builder().id(String.valueOf(i)).sourceFormat("CSV").build(),
                    100, TimeUnit.MILLISECONDS
            );
            assertTrue(offered, "Should be able to add to non-full queue");
        }

        boolean offered = queue.offer(
                Record.builder().id("overflow").sourceFormat("CSV").build(),
                100, TimeUnit.MILLISECONDS
        );
        assertFalse(offered, "Should not be able to add to full queue within timeout");
    }

    @Test
    @DisplayName("Consumer should drain queue under backpressure")
    void consumerShouldDrainQueueUnderBackpressure() throws InterruptedException {
        int capacity = 100;
        BlockingQueue<Record> queue = new LinkedBlockingQueue<>(capacity);
        AtomicInteger consumed = new AtomicInteger(0);

        Thread consumer = Thread.ofVirtual().start(() -> {
            while (consumed.get() < 200) {
                try {
                    Record record = queue.poll(500, TimeUnit.MILLISECONDS);
                    if (record != null) {
                        consumed.incrementAndGet();
                        Thread.sleep(1);
                    }
                } catch (InterruptedException e) {
                    break;
                }
            }
        });

        for (int i = 0; i < 200; i++) {
            queue.put(Record.builder().id(String.valueOf(i)).sourceFormat("CSV").build());
        }

        consumer.join(10_000);
        assertTrue(consumed.get() >= 200, "Consumer should have processed all 200 records, got: " + consumed.get());
    }
}
