package com.fanout.core.orchestrator;

import com.fanout.core.config.ApplicationConfig;
import com.fanout.core.config.ApplicationConfig.SinkConfig;
import com.fanout.core.metrics.MetricsCollector;
import com.fanout.core.metrics.MetricsReporter;
import com.fanout.core.model.Record;
import com.fanout.core.model.SinkResult;
import com.fanout.distribution.ratelimit.RateLimitedSink;
import com.fanout.distribution.sink.Sink;
import com.fanout.distribution.sink.SinkFactory;
import com.fanout.ingestion.parser.RecordParser;
import com.fanout.ingestion.reader.CsvFileReader;
import com.fanout.ingestion.reader.FileReader;
import com.fanout.ingestion.reader.FixedWidthFileReader;
import com.fanout.ingestion.reader.JsonlFileReader;
import com.fanout.resilience.dlq.DeadLetterQueue;
import com.fanout.resilience.retry.RetryHandler;
import com.fanout.transformation.factory.TransformationFactory;
import com.fanout.transformation.strategy.TransformationStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

public class FanOutOrchestrator implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(FanOutOrchestrator.class);

    private final ApplicationConfig config;
    private final MetricsCollector metricsCollector;
    private final MetricsReporter metricsReporter;
    private final RetryHandler retryHandler;
    private final DeadLetterQueue deadLetterQueue;

    private final List<SinkPipeline> sinkPipelines = new ArrayList<>();
    private final ExecutorService virtualThreadExecutor;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
    private final AtomicLong recordsIngested = new AtomicLong(0);

    private final List<Future<?>> consumerFutures = new ArrayList<>();

    public FanOutOrchestrator(ApplicationConfig config) throws IOException {
        this.config = config;

        this.metricsCollector = new MetricsCollector();
        this.metricsReporter = new MetricsReporter(metricsCollector, config.getObservability().metricsIntervalSeconds());

        this.retryHandler = new RetryHandler(
                config.getResilience().maxRetries(),
                config.getResilience().retryBackoffMs(),
                config.getResilience().retryBackoffMultiplier(),
                config.getResilience().maxRetryBackoffMs()
        );

        this.deadLetterQueue = new DeadLetterQueue(config.getDlq().outputPath());

        if (config.getConcurrency().virtualThreads()) {
            this.virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();
            log.info("Using Virtual Thread executor");
        } else {
            int poolSize = Math.max(16, config.getSinks().stream()
                    .mapToInt(SinkConfig::rateLimit)
                    .sum() / 10);
            poolSize = Math.min(poolSize, 256);
            this.virtualThreadExecutor = Executors.newFixedThreadPool(poolSize, r -> {
                Thread t = new Thread(r);
                t.setDaemon(true);
                return t;
            });
            log.info("Using fixed thread pool executor with {} threads", poolSize);
        }

        initializeSinkPipelines();

        log.info("FanOutOrchestrator initialized with {} sink pipelines", sinkPipelines.size());
    }

    private void initializeSinkPipelines() {
        for (SinkConfig sinkConfig : config.getSinks()) {

            Sink rawSink = SinkFactory.createSink(sinkConfig, virtualThreadExecutor);

            RateLimitedSink rateLimitedSink = new RateLimitedSink(rawSink, sinkConfig.rateLimit());

            BlockingQueue<Record> queue = new LinkedBlockingQueue<>(config.getConcurrency().queueCapacity());

            TransformationStrategy strategy = TransformationFactory.getStrategy(sinkConfig.transformFormat());

            metricsCollector.registerSink(sinkConfig.type());

            SinkPipeline pipeline = new SinkPipeline(
                    sinkConfig.type(), rateLimitedSink, queue, strategy, sinkConfig.transformFormat());
            sinkPipelines.add(pipeline);

            log.info("Sink pipeline created: type={}, format={}, rateLimit={}/s, queueCapacity={}",
                    sinkConfig.type(), sinkConfig.transformFormat(),
                    sinkConfig.rateLimit(), config.getConcurrency().queueCapacity());
        }
    }

    public void start(String inputFilePath) throws IOException {
        if (running.getAndSet(true)) {
            log.warn("Orchestrator is already running");
            return;
        }

        String filePath = inputFilePath != null ? inputFilePath : config.getSource().filePath();
        log.info("Starting fan-out pipeline: source={}, format={}", filePath, config.getSource().format());

        metricsReporter.start();

        startConsumers();

        try {
            ingestFile(filePath);
        } finally {

            log.info("Ingestion complete. Records ingested: {}. Signaling consumers to drain...",
                    recordsIngested.get());
            signalConsumersToStop();
        }
    }

    private void ingestFile(String filePath) throws IOException {
        FileReader fileReader = createFileReader();
        RecordParser parser = createParser(filePath);

        try (fileReader) {
            Stream<String> lines = fileReader.readLines(filePath);

            lines.forEach(line -> {
                if (shutdownRequested.get()) return;

                Record record = parser.parse(line);
                if (record == null) {

                    log.warn("Parse failed for line, routing to DLQ");
                    Record failedRecord = Record.builder()
                            .id("unparseable-" + recordsIngested.incrementAndGet())
                            .sourceFormat(config.getSource().format())
                            .field("rawLine", line.length() > 10_000 ? line.substring(0, 10_000) : line)
                            .build();
                    SinkResult parseFailure = SinkResult.failure("INGEST", "Parse failed", null);
                    deadLetterQueue.write(failedRecord, parseFailure, 0, "INGEST");
                    metricsCollector.recordIngested();
                    metricsCollector.recordFailure("INGEST");
                    metricsCollector.recordDlq();
                    return;
                }

                distributeToQueues(record);
                recordsIngested.incrementAndGet();
                metricsCollector.recordIngested();

                if (recordsIngested.get() % 10_000 == 0) {
                    log.info("Ingested {} records so far...", recordsIngested.get());
                }
            });
        } catch (Exception e) {
            log.error("Error during file ingestion: {}", e.getMessage(), e);
            throw e instanceof IOException ioe ? ioe : new IOException("Ingestion failed", e);
        }
    }

    private void distributeToQueues(Record record) {
        for (SinkPipeline pipeline : sinkPipelines) {
            try {
                boolean offered = pipeline.queue().offer(
                        record,
                        config.getConcurrency().offerTimeoutMs(),
                        TimeUnit.MILLISECONDS
                );
                if (!offered) {
                    log.warn("Backpressure: queue full for sink {} — record {} delayed",
                            pipeline.sinkType(), record.getId());

                    pipeline.queue().put(record);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.error("Interrupted while distributing record {}", record.getId());
            }
        }
    }

    private void startConsumers() {
        for (SinkPipeline pipeline : sinkPipelines) {

            int consumerCount = Math.max(1, config.getSinks().stream()
                    .filter(s -> s.type().equals(pipeline.sinkType()))
                    .mapToInt(SinkConfig::rateLimit)
                    .findFirst()
                    .orElse(10) / 10);
            consumerCount = Math.min(consumerCount, 100);

            for (int i = 0; i < consumerCount; i++) {
                Future<?> future = virtualThreadExecutor.submit(() -> consumeFromQueue(pipeline));
                consumerFutures.add(future);
            }
            log.info("Started {} consumer(s) for sink {}", consumerCount, pipeline.sinkType());
        }
    }

    private void consumeFromQueue(SinkPipeline pipeline) {
        log.debug("Consumer started for sink: {}", pipeline.sinkType());

        while (!shutdownRequested.get() || !pipeline.queue().isEmpty()) {
            try {
                Record record = pipeline.queue().poll(1, TimeUnit.SECONDS);
                if (record == null) continue;

                processRecord(pipeline, record);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.debug("Consumer interrupted for sink: {}", pipeline.sinkType());
                break;
            } catch (Exception e) {
                log.error("Unexpected error in consumer for sink {}: {}",
                        pipeline.sinkType(), e.getMessage(), e);
            }
        }

        log.debug("Consumer stopped for sink: {}", pipeline.sinkType());
    }

    private void processRecord(SinkPipeline pipeline, Record record) {
        try {

            byte[] data = pipeline.strategy().transform(record);

            retryHandler.executeWithRetry(pipeline.sink(), data, record)
                    .thenAccept(retryResult -> {
                        if (retryResult.successful()) {
                            metricsCollector.recordSuccess(pipeline.sinkType());
                        } else {
                            metricsCollector.recordFailure(pipeline.sinkType());

                            deadLetterQueue.write(record, retryResult.sinkResult(),
                                    retryResult.attemptsMade(), pipeline.sinkType());
                            metricsCollector.recordDlq();
                        }
                    })
                    .exceptionally(throwable -> {
                        log.error("Error processing record {} for sink {}: {}",
                                record.getId(), pipeline.sinkType(), throwable.getMessage());
                        metricsCollector.recordFailure(pipeline.sinkType());
                        return null;
                    })
                    .join();

        } catch (Exception e) {
            log.error("Failed to process record {} for sink {}: {}",
                    record.getId(), pipeline.sinkType(), e.getMessage(), e);
            metricsCollector.recordFailure(pipeline.sinkType());

            SinkResult failureResult = SinkResult.failure(pipeline.sinkType(),
                    "Pre-send failure: " + e.getMessage(), e);
            deadLetterQueue.write(record, failureResult, 0, pipeline.sinkType());
            metricsCollector.recordDlq();
        }
    }

    private FileReader createFileReader() {
        String format = config.getSource().format().toUpperCase();
        return switch (format) {
            case "CSV" -> new CsvFileReader();
            case "JSONL" -> new JsonlFileReader();
            case "FIXED_WIDTH" -> new FixedWidthFileReader(config.getSource().fixedWidthColumns());
            default -> throw new IllegalArgumentException("Unsupported source format: " + format);
        };
    }

    private RecordParser createParser(String filePath) throws IOException {
        String format = config.getSource().format().toUpperCase();
        return switch (format) {
            case "CSV" -> {

                String headerLine;
                try (BufferedReader br = Files.newBufferedReader(Path.of(filePath))) {
                    headerLine = br.readLine();
                }
                if (headerLine == null || headerLine.isBlank()) {
                    throw new IOException("CSV file is empty or has no header");
                }
                yield RecordParser.forCsv(headerLine);
            }
            case "JSONL" -> RecordParser.forJsonl();
            case "FIXED_WIDTH" -> RecordParser.forFixedWidth(config.getSource().fixedWidthColumns());
            default -> throw new IllegalArgumentException("Unsupported source format: " + format);
        };
    }

    private void signalConsumersToStop() {
        shutdownRequested.set(true);

        for (Future<?> future : consumerFutures) {
            try {
                future.get(30, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                log.warn("Consumer did not complete within timeout");
                future.cancel(true);
            } catch (Exception e) {
                log.warn("Error waiting for consumer: {}", e.getMessage());
            }
        }
    }

    public void requestShutdown() {
        log.info("Shutdown requested...");
        shutdownRequested.set(true);
    }

    @Override
    public void close() {
        log.info("Closing FanOutOrchestrator...");

        shutdownRequested.set(true);

        for (SinkPipeline pipeline : sinkPipelines) {
            try {
                pipeline.sink().close();
            } catch (Exception e) {
                log.warn("Error closing sink {}: {}", pipeline.sinkType(), e.getMessage());
            }
        }

        virtualThreadExecutor.shutdown();
        try {
            if (!virtualThreadExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                virtualThreadExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            virtualThreadExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }

        try {
            deadLetterQueue.flush();
            deadLetterQueue.close();
        } catch (IOException e) {
            log.error("Error closing DLQ: {}", e.getMessage(), e);
        }

        metricsReporter.reportFinal();
        metricsReporter.close();

        running.set(false);
        log.info("FanOutOrchestrator closed.");
    }

    public MetricsCollector getMetricsCollector() {
        return metricsCollector;
    }

    public long getRecordsIngested() {
        return recordsIngested.get();
    }

    private record SinkPipeline(
            String sinkType,
            Sink sink,
            BlockingQueue<Record> queue,
            TransformationStrategy strategy,
            String transformFormat
    ) {}
}
