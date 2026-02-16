# High-Throughput Fan-Out Engine

A distributed data fan-out and transformation engine built in Java that reads records from flat files and dispatches them to multiple specialized sinks with different data formats, ensuring proper throttling, backpressure, and resilience.

**Java**: 13+ (Virtual Threads optional on Java 19+)

---

## Quick Start

```bash
# Build
mvn clean compile

# Run (from project root so data/sample.csv is found)
mvn exec:java "-Dexec.mainClass=com.zeotap.fanout.FanOutEngine"
```

**Windows (PowerShell):** Set `JAVA_HOME` if needed, then:

```powershell
$env:JAVA_HOME = "C:\Program Files\Java\jdk-13.0.2"   # or your JDK path
mvn exec:java "-Dexec.mainClass=com.zeotap.fanout.FanOutEngine"
```

Sample output: status every 5 seconds with records read, throughput, and per-sink success/failure counts.

---

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Setup Instructions](#setup-instructions)
4. [Design Decisions](#design-decisions)
5. [Assumptions](#assumptions)
6. [AI Prompts Used](#ai-prompts-used)

## Overview

This application implements a high-throughput data processing pipeline that:
- **Ingests** data from CSV, JSONL, or Fixed-width files using streaming (no full file loading)
- **Transforms** data to different formats (JSON, Protobuf, XML, Avro/CQL Map) using the Strategy pattern
- **Distributes** data to multiple mock sinks (REST API, gRPC, Message Queue, Wide-Column DB)
- **Throttles** requests per sink using configurable rate limits
- **Handles** backpressure using BlockingQueue
- **Retries** failed operations up to 3 times with exponential backoff
- **Monitors** progress with periodic status updates

## Architecture

### Data Flow Diagram

```
┌─────────────┐
│ Source File │ (CSV/JSONL/Fixed-width)
│  (Streaming)│
└──────┬──────┘
       │
       ▼
┌─────────────────┐
│ File Reader     │ (Streams records one-by-one)
│ (Factory)       │
└──────┬──────────┘
       │
       ▼
┌─────────────────┐
│ BlockingQueue   │ (Backpressure buffer)
│  (10,000 items) │
└──────┬──────────┘
       │
       ├─────────────────┬─────────────────┬─────────────────┐
       ▼                 ▼                 ▼                 ▼
┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│ Transformer │  │ Transformer │  │ Transformer │  │ Transformer │
│  (Strategy) │  │  (Strategy) │  │  (Strategy) │  │  (Strategy) │
└──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
       │                 │                 │                 │
       ▼                 ▼                 ▼                 ▼
┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│ REST Sink   │  │ gRPC Sink   │  │ MQ Sink     │  │ DB Sink     │
│ (Rate Limit)│  │ (Rate Limit)│  │ (Rate Limit)│  │ (Rate Limit)│
└─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘
```

### Component Layers

1. **Ingestion Layer**
   - `FileReader` interface with implementations: `CsvFileReader`, `JsonlFileReader`, `FixedWidthFileReader`
   - `FileReaderFactory` for creating appropriate readers
   - Streams records without loading entire file into memory

2. **Transformation Layer**
   - `Transformer` interface (Strategy pattern)
   - Implementations: `JsonTransformer`, `ProtobufTransformer`, `XmlTransformer`, `AvroTransformer`
   - `TransformerFactory` for creating transformers based on sink type

3. **Distribution Layer**
   - `Sink` interface with mock implementations
   - `RestApiSink`, `GrpcSink`, `MessageQueueSink`, `WideColumnDbSink`
   - Each sink uses `RateLimiter` (Bucket4j) for throttling
   - `SinkFactory` for creating sinks

4. **Orchestration Layer**
   - `FanOutOrchestrator` coordinates the entire pipeline
   - Uses a thread pool for parallel processing (Virtual Threads on Java 19+ if enabled)
   - Implements retry logic with exponential backoff
   - Provides observability with periodic status updates

## Setup Instructions

### Prerequisites

- **Java 13 or higher** (Java 19+ for Virtual Threads; otherwise a thread pool is used)
- **Maven 3.6+**

### Build the Project

```bash
mvn clean compile
```

### Run Tests

```bash
mvn test
```

### Run the Application

```bash
# Using Maven exec plugin (run from project root)
mvn exec:java "-Dexec.mainClass=com.zeotap.fanout.FanOutEngine"

# With memory limit (for large files)
mvn exec:java "-Dexec.mainClass=com.zeotap.fanout.FanOutEngine" "-Dexec.jvmArgs=-Xmx512m"

# Or build JAR and run
mvn package
java -Xmx512m -cp "target/fan-out-engine-1.0.0.jar;target/classes" com.zeotap.fanout.FanOutEngine
```

**Note:** Run from the project root so the config path `data/sample.csv` resolves correctly.

Optional scripts (if Maven is on `PATH`):
- **Windows:** `run.bat` or `run-app.ps1`
- **Linux/macOS:** `./run.sh`

### Configuration

Edit `src/main/resources/application.yaml` to configure:
- Source file path and type
- Sink endpoints and rate limits
- Retry settings
- Concurrency settings
- Observability interval

Example configuration:
```yaml
source:
  file:
    path: "data/sample.csv"
    type: "CSV"

sinks:
  - name: "REST_API"
    type: "REST"
    rateLimit: 50
    endpoint: "https://api.example.com/v1/data"
    enabled: true
```

## Design Decisions

### Concurrency Model

**Decision**: Use a thread pool for parallel sink processing (Virtual Threads on Java 19+ when available).

**Rationale**:
- Thread pool works on Java 13+; Virtual Threads (Java 19+) give lighter concurrency when enabled
- Each sink runs in parallel without overwhelming the system
- Scales with available CPU cores
- Fixed-size pool: `Executors.newFixedThreadPool(cores * 2)` (or Virtual Thread executor on Java 19+)

### Backpressure Handling

**Decision**: Use `BlockingQueue` with configurable buffer size (default 10,000).

**Rationale**:
- `BlockingQueue.put()` blocks when full, preventing memory overflow
- Producer (file reader) blocks when sinks are slow
- Prevents OOM errors even with large files
- Configurable buffer size allows tuning based on memory constraints

**Implementation**: `LinkedBlockingQueue<Record>` with size from config

### Retry Logic

**Decision**: Maximum 3 retries with exponential backoff.

**Rationale**:
- Prevents infinite retry loops
- Exponential backoff reduces load on failing services
- Configurable max attempts and backoff duration
- Records failures in metrics for observability

**Implementation**: `RetryHandler` class with exponential backoff: `backoffMs * attempt`

### Rate Limiting

**Decision**: Use Bucket4j library for token bucket algorithm.

**Rationale**:
- Industry-standard rate limiting library
- Smooth rate limiting (not bursty)
- Per-sink rate limits prevent overwhelming downstream services
- Non-blocking `tryConsume()` with fallback to blocking `consume()`

### Design Patterns

1. **Strategy Pattern**: Used for transformers - easy to add new formats without modifying orchestrator
2. **Factory Pattern**: Used for creating file readers, transformers, and sinks - centralizes object creation
3. **Observer Pattern**: Implicitly used via metrics collection - sinks report to metrics observers

### Memory Management

**Decision**: Stream-based file reading, never load entire file.

**Rationale**:
- Files can be up to 100GB
- Application must run with `-Xmx512m`
- Streaming ensures constant memory usage regardless of file size
- Each record is processed and discarded immediately after fan-out

## Assumptions

1. **File Format Assumptions**:
   - CSV files have headers in the first row
   - JSONL files have one JSON object per line
   - Fixed-width files use first 20 characters as ID

2. **Network Assumptions**:
   - Mock sinks simulate network latency (5-15ms for REST, 2-7ms for gRPC)
   - Occasional failures are simulated (5% REST, 3% gRPC, 2% MQ, 1% DB)
   - Failures are transient and can be retried

3. **Data Assumptions**:
   - Records have an ID field (or first column/value used as ID)
   - All data can be represented as key-value pairs
   - Transformation failures are logged but don't stop processing

4. **Configuration Assumptions**:
   - Configuration file is in YAML format
   - All sinks are enabled by default
   - Rate limits are per-second values

5. **Performance Assumptions**:
   - System runs on multi-core machines
   - Disk I/O is not the bottleneck
   - Network latency is the primary constraint

## AI Prompts Used

### Initial Design Prompt
```
Build a Java application that reads records from flat files and dispatches them to multiple sinks with different formats. Requirements include:
- Streaming file reading (no full file loading)
- Strategy pattern for transformations
- Rate limiting per sink
- Backpressure handling
- Retry logic (max 3 attempts)
- Virtual Threads for concurrency
- Observability with status updates
- Unit and integration tests
```

### Architecture Refinement Prompt
```
Implement a fan-out orchestrator that:
- Uses BlockingQueue for backpressure
- Processes records in parallel for each sink
- Implements retry with exponential backoff
- Tracks metrics per sink
- Reports status every 5 seconds
```

### Testing Prompt
```
Create unit tests for transformers and integration tests for orchestrator using Mockito. Tests should verify:
- Correct transformation formats
- Retry logic behavior
- Metrics tracking
- Error handling
```

## Project Structure

```
zeotap1/
├── src/
│   ├── main/
│   │   ├── java/com/zeotap/fanout/
│   │   │   ├── config/          # Configuration classes
│   │   │   ├── ingestion/       # File readers
│   │   │   ├── transformation/  # Transformers (Strategy)
│   │   │   ├── sink/            # Sink implementations
│   │   │   ├── orchestrator/   # Orchestration logic
│   │   │   └── FanOutEngine.java
│   │   └── resources/
│   │       └── application.yaml
│   └── test/
│       └── java/com/zeotap/fanout/
│           ├── transformation/  # Transformer tests
│           └── orchestrator/   # Orchestrator tests
├── data/
│   └── sample.csv               # Sample input file
├── pom.xml                      # Maven build file
├── run.bat / run.sh / run-app.ps1  # Run scripts (optional)
├── RUNNING.md                   # Detailed run & troubleshooting
└── README.md                    # This file
```

## Features

✅ Streaming file reading (CSV, JSONL, Fixed-width)  
✅ Strategy pattern for transformations  
✅ Multiple sink types (REST, gRPC, MQ, DB)  
✅ Rate limiting per sink (Bucket4j)  
✅ Backpressure handling (BlockingQueue)  
✅ Retry logic with exponential backoff  
✅ Thread pool / Virtual Threads (Java 19+) for concurrency  
✅ Observability with periodic status updates  
✅ Zero data loss (all records accounted for)  
✅ Extensible design (easy to add 5th sink)  
✅ Unit and integration tests  
✅ Memory-efficient (runs with -Xmx512m)  

## Troubleshooting

| Issue | Solution |
|-------|----------|
| `JAVA_HOME is not defined` | Set `JAVA_HOME` to your JDK install (e.g. `C:\Program Files\Java\jdk-13.0.2`). |
| Source file not found | Run from the project root so `data/sample.csv` (or your path in config) exists. |
| Maven not found | Install [Maven](https://maven.apache.org/download.cgi) and add `bin` to `PATH`. |
| OutOfMemoryError | Run with `-Xmx512m`; the app is designed to stream and run in limited heap. |

See `RUNNING.md` for more run options and expected output.

## License

This project is created for the Zeotap Backend Engineering Challenge.
