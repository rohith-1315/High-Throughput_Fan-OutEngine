# Data Fan-Out Engine

A high-performance distributed data fan-out engine built with **Java 21 Virtual Threads**. The system reads large files via streaming, transforms records into multiple formats (JSON, Protobuf, XML, Avro), and distributes them to multiple sink types with rate limiting, retry logic, and zero data loss guarantees.

---

## Architecture

```mermaid
sequenceDiagram
    participant FileReader
    participant Orchestrator
    participant Queue1 as REST Queue
    participant Queue2 as gRPC Queue
    participant Queue3 as MQ Queue
    participant Queue4 as DB Queue
    participant Transformer
    participant Sink
    participant DLQ
    participant Metrics

    FileReader->>Orchestrator: Stream<Record>
    loop For each record
        Orchestrator->>Queue1: offer(record)
        Orchestrator->>Queue2: offer(record)
        Orchestrator->>Queue3: offer(record)
        Orchestrator->>Queue4: offer(record)
    end
    
    par Parallel Processing
        Queue1->>Transformer: take() & transform(JSON)
        Transformer->>Sink: send(REST)
        Sink-->>Metrics: update(success/failure)
        Sink-->>DLQ: write(if max retries)
    and
        Queue2->>Transformer: take() & transform(Protobuf)
        Transformer->>Sink: send(gRPC)
        Sink-->>Metrics: update(success/failure)
        Sink-->>DLQ: write(if max retries)
    and
        Queue3->>Transformer: take() & transform(XML)
        Transformer->>Sink: send(MQ)
        Sink-->>Metrics: update(success/failure)
        Sink-->>DLQ: write(if max retries)
    and
        Queue4->>Transformer: take() & transform(Avro)
        Transformer->>Sink: send(DB)
        Sink-->>Metrics: update(success/failure)
        Sink-->>DLQ: write(if max retries)
    end
    
    loop Every 5 seconds
        Metrics->>Orchestrator: Report throughput & counts
    end
```

## Pipeline Architecture

```
┌─────────────┐     ┌──────────────┐     ┌────────────────────┐     ┌──────────────┐
│  Ingestion   │────▶│ Orchestrator │────▶│  Transformation    │────▶│ Distribution │
│  (Streaming) │     │  (Fan-Out)   │     │  (Strategy Pattern)│     │ (Rate-Limited│
│              │     │              │     │                    │     │  Mock Sinks) │
│ • CSV        │     │ • Virtual    │     │ • JSON (Jackson)   │     │ • REST API   │
│ • JSONL      │     │   Threads    │     │ • Protobuf         │     │ • gRPC       │
│ • Fixed-Width│     │ • Blocking   │     │ • XML              │     │ • Message Q  │
│              │     │   Queues     │     │ • Avro             │     │ • Wide-Col DB│
└─────────────┘     └──────────────┘     └────────────────────┘     └──────────────┘
                           │                                               │
                    ┌──────┴──────┐                                 ┌──────┴──────┐
                    │  Metrics    │                                 │  Resilience  │
                    │  Reporter   │                                 │ • Retry      │
                    │  (5s cycle) │                                 │ • DLQ        │
                    └─────────────┘                                 └─────────────┘
```

## Prerequisites

| Requirement | Version | Purpose |
|-------------|---------|----------|
| **Java JDK** | **21+** | Virtual Threads, Records, Pattern Matching, `--enable-preview` |
| **Apache Maven** | **3.8.5+** | Build, dependency management, test execution |
| **Docker** *(optional)* | 20+ | Containerized execution via Dockerfile / docker-compose |

### Verify your environment

```bash
java -version     # Must show 21 or higher
mvn -version      # Must show 3.8.5 or higher
```

---

## Quick Start

### Build the project

```bash
mvn clean package -DskipTests
```

### Run with default configuration

```bash
java --enable-preview -Xmx512m -XX:+UseZGC -jar target/data-fanout-engine-1.0.0-SNAPSHOT.jar
```

### Run with custom configuration

```bash
java --enable-preview -Xmx512m -XX:+UseZGC -jar target/data-fanout-engine-1.0.0-SNAPSHOT.jar sample-config.yaml sample-input.csv
```

### Run tests

```bash
mvn clean test
```

### Docker execution

```bash
docker compose up --build
```

## Project Structure

```
src/main/java/com/fanout/
├── Application.java                          # Entry point
├── core/
│   ├── config/
│   │   └── ApplicationConfig.java            # YAML configuration loader
│   ├── metrics/
│   │   ├── MetricsCollector.java             # Thread-safe counters
│   │   └── MetricsReporter.java              # Scheduled console reporter
│   ├── model/
│   │   ├── Record.java                       # Immutable domain record
│   │   └── SinkResult.java                   # Sink operation result
│   └── orchestrator/
│       └── FanOutOrchestrator.java           # Core pipeline orchestrator
├── ingestion/
│   ├── parser/
│   │   └── RecordParser.java                 # Raw line → Record converter
│   └── reader/
│       ├── FileReader.java                   # Streaming reader interface
│       ├── CsvFileReader.java                # CSV with header skip
│       ├── JsonlFileReader.java              # JSON Lines reader
│       └── FixedWidthFileReader.java         # Fixed-width record reader
├── transformation/
│   ├── factory/
│   │   └── TransformationFactory.java        # Strategy factory with caching
│   └── strategy/
│       ├── TransformationStrategy.java       # Strategy interface
│       ├── TransformationException.java      # Transformation error
│       ├── JsonTransformationStrategy.java   # Record → JSON
│       ├── ProtobufTransformationStrategy.java # Record → Protobuf binary
│       ├── XmlTransformationStrategy.java    # Record → XML
│       └── AvroTransformationStrategy.java   # Record → Avro binary
├── distribution/
│   ├── ratelimit/
│   │   └── RateLimitedSink.java              # Guava RateLimiter decorator
│   └── sink/
│       ├── Sink.java                         # Async sink interface
│       ├── SinkFactory.java                  # Sink creation factory
│       ├── RestApiSink.java                  # Mock HTTP/2 POST sink
│       ├── GrpcSink.java                     # Mock gRPC unary sink
│       ├── MessageQueueSink.java             # Mock Kafka/RabbitMQ sink
│       └── WideColumnDbSink.java             # Mock Cassandra UPSERT sink
└── resilience/
    ├── dlq/
    │   └── DeadLetterQueue.java              # JSONL dead letter queue
    └── retry/
        └── RetryHandler.java                 # Exponential backoff retry
```

## Design Decisions

| Aspect | Decision | Rationale |
|--------|----------|-----------|
| **Concurrency** | Virtual Threads (Java 21) | Lightweight, scales to millions of threads, perfect for I/O-bound sink operations |
| **Backpressure** | BlockingQueue per sink (capacity: 10,000) | Bounded queues prevent OOM, natural flow control slows down file reading |
| **Rate Limiting** | Guava RateLimiter (token bucket) | Production-ready, configurable permits/sec, blocks when exceeded |
| **Retry** | Exponential backoff (100ms × 2^n, max 5s, 3 attempts) | Prevents thundering herd, gives downstream time to recover |
| **Memory** | Streaming with BufferedReader | Processes 100GB+ files with only 512MB heap via lazy `Stream<String>` |
| **Extensibility** | Strategy + Factory patterns | New sinks/formats require only a new strategy class |
| **Zero Data Loss** | Dead Letter Queue (JSONL file) | Every record ends in success or DLQ — fully accounted |
| **Configuration** | YAML (SnakeYAML) | Human-readable, supports complex nested structures |
| **Observability** | Scheduled metrics every 5s | Real-time throughput visibility without external dependencies |

## Configuration

See `sample-config.yaml` for a complete example. Key sections:

- **source**: Input file path and format (CSV/JSONL/FIXED_WIDTH)
- **sinks**: Array of sink configurations with type, rate limit, transform format, and mock parameters
- **concurrency**: Virtual thread and queue settings
- **resilience**: Retry policy (max attempts, backoff parameters)
- **observability**: Metrics reporting interval
- **dlq**: Dead letter queue output path

## Metrics Output

The engine reports metrics every N seconds (configurable). Source-record counts are separated from per-sink aggregates so throughput is never inflated:

**Periodic report:**

```
╔══════════════════════════════════════════════════════════════╗
║ [SOURCE]  Ingested: 20 | Throughput: 20 rec/s               ║
║ [SINKS]   Sent: 80 | Sink Throughput: 80 rec/s              ║
║ [TOTALS]  Success: 80 | Failure: 0 | DLQ: 0                 ║
╠══════════════════════════════════════════════════════════════╣
║ [REST_API      ] Success:       20 | Failure:      0 | Rate:     50 rec/s ║
║ [GRPC          ] Success:       20 | Failure:      0 | Rate:    100 rec/s ║
║ [MESSAGE_QUEUE ] Success:       20 | Failure:      0 | Rate:    200 rec/s ║
║ [WIDE_COLUMN_DB] Success:       20 | Failure:      0 | Rate:  1,000 rec/s ║
╚══════════════════════════════════════════════════════════════╝
```

**Final summary:**

```
========== FINAL METRICS REPORT ==========
[FINAL] Source Records Ingested: 20
[FINAL] Total Sink Sends:       80
[FINAL] Total Success:          80
[FINAL] Total Failure:          0
[FINAL] Total DLQ:              0
[FINAL] REST_API       Success: 20 | Failure: 0
[FINAL] GRPC           Success: 20 | Failure: 0
[FINAL] MESSAGE_QUEUE  Success: 20 | Failure: 0
[FINAL] WIDE_COLUMN_DB Success: 20 | Failure: 0
==========================================
```

## Test Coverage

**33 tests** across 7 test classes, all passing:

| Test Class | Tests | What It Covers |
|------------|-------|----------------|
| `TransformationStrategyTest` | 10 | JSON, Protobuf, XML, Avro serialization & round-trip correctness |
| `FileReaderTest` | 7 | CSV, JSONL, Fixed-Width reading, empty files, missing file errors |
| `RetryHandlerTest` | 6 | Immediate success, retry-then-succeed, max-retries exhaustion, non-retryable errors |
| `RateLimiterTest` | 3 | Token-bucket throttling accuracy, sink delegation |
| `OrchestratorIntegrationTest` | 2 | Full happy path (100 records × 2 sinks), error path with 100% failure → DLQ |
| `BackpressureTest` | 2 | Queue saturation, backpressure propagation to producer |
| `ConcurrencyTest` | 3 | AtomicLong thread-safety under 100 threads, Record immutability, concurrent parsing |

```bash
# Run all tests
mvn clean test

# Run a specific test class
mvn test -Dtest=OrchestratorIntegrationTest

# Run a single test method
mvn test -Dtest="RetryHandlerTest#shouldRetryAndEventuallySucceed"
```

---

## Non-Functional Requirements & Bonus Features

### 🔒 Security

| Feature | Implementation |
|---------|----------------|
| **Input Sanitization** | XML transformation escapes `<`, `>`, `&`, `"`, `'` to prevent XML injection attacks |
| **DLQ Raw Line Truncation** | Unparseable lines are truncated to 10,000 chars before DLQ write, preventing memory-bomb attacks via malformed input |
| **No External Network Calls** | All sinks are mock implementations — no credentials, no open ports, no data exfiltration risk |
| **Daemon Threads** | Platform thread pool uses daemon threads so the JVM never hangs on shutdown |
| **Immutable Domain Objects** | `Record` is deeply immutable (unmodifiable map, final fields) — no shared mutable state between threads |
| **Shutdown Hook** | Graceful shutdown via `Runtime.addShutdownHook()` ensures DLQ flush, sink close, and metrics report before exit |

### ⚡ Performance

| Feature | Implementation |
|---------|----------------|
| **Virtual Threads (Project Loom)** | Java 21 `Executors.newVirtualThreadPerTaskExecutor()` — scales to millions of concurrent I/O-bound tasks without platform thread exhaustion |
| **Streaming File I/O** | `BufferedReader.lines()` returns a lazy `Stream<String>` — processes 100GB+ files with < 512MB heap |
| **ZGC Garbage Collector** | `-XX:+UseZGC` for sub-millisecond GC pauses, critical for sustained throughput |
| **Bounded Blocking Queues** | Per-sink `LinkedBlockingQueue(capacity)` provides natural backpressure — producer slows when consumers can't keep up |
| **Token-Bucket Rate Limiting** | Guava `RateLimiter` per sink — prevents downstream overload with configurable permits/sec |
| **Dedicated Executor Injection** | Sinks use the orchestrator's executor (not ForkJoin common pool) — avoids thread starvation across unrelated tasks |
| **Concurrent Transformation Caching** | `TransformationFactory` caches strategy instances in `ConcurrentHashMap` — no repeated object creation |
| **Lock-Free Metrics** | `AtomicLong` counters for all metrics — zero contention under high concurrency |

### 🛡️ Reliability & Zero Data Loss

| Feature | Implementation |
|---------|----------------|
| **Dead Letter Queue** | Every record that fails all retries is written to a JSONL DLQ file with full context (record, error, retry count, sink type) |
| **Parse Failure Accounting** | Unparseable lines don't get silently dropped — they create a synthetic record, write to DLQ under sink type `INGEST`, and increment failure + DLQ counters |
| **Transformation Failure DLQ** | Records that fail during transformation (pre-send) are captured in DLQ with a `Pre-send failure` result |
| **Exponential Backoff Retry** | Configurable retry with `initialBackoff × multiplier^attempt`, capped at `maxBackoff` — prevents thundering herd on transient failures |
| **Graceful Shutdown** | On `Ctrl+C` / SIGTERM: stop ingestion → drain all queues → close sinks → flush DLQ → print final metrics |
| **Thread-Safe DLQ Writer** | Synchronized write lock ensures no interleaved JSONL lines under concurrent writes from multiple sink threads |

### 📊 Observability

| Feature | Implementation |
|---------|----------------|
| **Separate Ingestion vs Sink Metrics** | Source-record throughput tracked independently from per-sink send counts — throughput is never inflated |
| **Periodic Console Dashboard** | Box-drawn metrics table every N seconds with per-sink success/failure/rate breakdown |
| **Final Summary Report** | Printed on shutdown: total ingested, total sink sends, per-sink success/failure, DLQ count |
| **Structured Logging** | SLF4J + Logback with rolling file appender (10MB × 5 files), separate console + file outputs |
| **Progress Logging** | Every 10,000 records ingested, a progress log line is emitted |

### 🏗️ Extensibility

| Feature | Implementation |
|---------|----------------|
| **Strategy Pattern** | New transformation formats require only a new `TransformationStrategy` implementation + factory registration |
| **Factory Pattern** | `SinkFactory` and `TransformationFactory` decouple creation from usage — new sink types are a single switch case |
| **YAML Configuration** | All behavior (source format, sink count, rate limits, retry policy, queue sizes) is externalized — zero code changes for tuning |
| **Multi-Format Ingestion** | CSV, JSONL, and Fixed-Width readers share the `FileReader` interface — new formats plug in cleanly |
| **Configurable Threading Model** | `virtualThreads: true/false` in YAML switches between Virtual Threads and a fixed platform thread pool — no code change |

### 🐳 Containerization

| Feature | Implementation |
|---------|----------------|
| **Multi-Stage Docker Build** | `eclipse-temurin:21-jdk-alpine` for build, `eclipse-temurin:21-jre-alpine` for runtime — minimal image size |
| **Docker Compose** | Full stack with fan-out engine + mock REST API; optional Kafka and Cassandra services pre-configured (commented) |
| **Volume Mounts** | Config, input, DLQ, and logs mapped to host for inspection |

---

## Assumptions

1. **Record Format**: All source files contain structured tabular data with a consistent schema per file
2. **Network Conditions**: Sinks are mock implementations with configurable latency (1–50ms) and error rates (0–100%)
3. **Ordering**: Record ordering is maintained per-sink but not guaranteed across sinks (parallel consumers)
4. **Idempotency**: Retried records may be delivered more than once; downstream sinks are assumed idempotent
5. **File Encoding**: UTF-8 encoding for all input and output files
6. **Single File Input**: The engine processes one input file per run (restartable for multiple files)

---

## Performance Benchmarks

| Metric | Value |
|--------|-------|
| **Heap Usage** | < 512MB (streaming I/O, no full-file buffering) |
| **Aggregate Throughput** | ~1,350 rec/s per source record (4 sinks × rate limits) |
| **Sink Latency** | 1–50ms (configurable per sink) |
| **Virtual Threads** | Thousands of concurrent I/O-bound tasks |
| **Data Loss** | **Zero** — every line accounted for (success, failure, or DLQ) |
| **Startup Time** | < 2 seconds |
| **Shutdown** | Graceful drain + flush in < 10 seconds |

---

## Docker Support

```bash
# Build & run the full stack
docker compose up --build

# Run only the engine
docker build -t fanout-engine .
docker run --rm fanout-engine

# Stop all services
docker compose down
```

