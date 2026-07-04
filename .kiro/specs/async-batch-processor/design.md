# Design Document: Async Batch Processor

## Overview

An asynchronous batch evaluation engine built on Python/FastAPI that ingests large prompt arrays, distributes inference calls across a bounded async worker pool, manages upstream rate-limiting via adaptive backpressure, isolates partial failures, and aggregates results into structured reports. Designed for deployment on DigitalOcean with a lightweight web UI and CI/CD pipeline.

---

## System-Level Block Diagram

```mermaid
graph TB
    subgraph "Client Layer"
        WebUI[Web UI - SPA]
        API_Client[REST Client]
    end

    subgraph "API Gateway"
        FastAPI[FastAPI Server]
    end

    subgraph "Core Engine"
        JobManager[Job Manager]
        ChunkDispatcher[Chunk Dispatcher]
        WorkerPool[Worker Pool + Semaphore]
        BackpressureCtrl[Backpressure Controller]
        ResultAggregator[Result Aggregator]
    end

    subgraph "External"
        LLM[LLM Inference Endpoint]
    end

    subgraph "State"
        StateStore[In-Memory State Store]
    end

    subgraph "Phase 2"
        Persister[Streaming Persister → DO Spaces]
        Webhook[Webhook Notifier]
    end

    WebUI --> FastAPI
    API_Client --> FastAPI
    FastAPI --> JobManager
    JobManager --> ChunkDispatcher
    ChunkDispatcher --> WorkerPool
    WorkerPool --> BackpressureCtrl
    BackpressureCtrl --> LLM
    WorkerPool --> ResultAggregator
    ResultAggregator --> StateStore
    JobManager --> StateStore
    ResultAggregator -.-> Persister
    JobManager -.-> Webhook
```

---

## Data Flow Diagram

```mermaid
sequenceDiagram
    participant C as Client
    participant API as FastAPI
    participant JM as Job Manager
    participant CD as Chunk Dispatcher
    participant WP as Worker Pool
    participant BP as Backpressure Ctrl
    participant LLM as Inference Endpoint
    participant RA as Result Aggregator
    participant SS as State Store

    C->>API: POST /jobs {file_path}
    API->>JM: create_job(file_path)
    JM->>SS: store job(queued)
    JM-->>API: Job_ID
    API-->>C: 202 Accepted {job_id}

    Note over JM: Background task starts
    JM->>CD: dispatch(job_id, file_path)
    CD->>CD: stream_chunks(file_path, chunk_size)
    
    loop For each Chunk
        CD->>WP: submit_chunk(chunk)
        WP->>SS: update counters(pending)
        
        par For each item in chunk (bounded by semaphore)
            WP->>BP: invoke(prompt_item)
            BP->>LLM: POST /inference
            alt 200 OK
                LLM-->>BP: response
                BP-->>WP: result
                WP->>RA: collect(result)
            else 429 Rate Limited
                BP->>BP: backoff + jitter + retry
                BP->>WP: reduce_concurrency()
                BP->>LLM: retry POST /inference
            else 5xx Error (after retries)
                BP-->>WP: failure
                WP->>RA: collect_error(item, error)
            end
        end
        
        RA->>SS: flush_batch(results)
    end

    RA->>SS: finalize(job_id, report)
    SS->>SS: status → completed
```

---

## High-Level Design (HLD)

### Component Overview

| Component | Responsibility | Phase |
|-----------|---------------|-------|
| **FastAPI Server** | HTTP routing, request validation, static file serving | 1 |
| **Job Manager** | Job lifecycle, background task orchestration | 1 |
| **Chunk Dispatcher** | Streaming file parse, chunking, dispatch control | 1 |
| **Worker Pool** | Bounded concurrency via semaphore, task execution | 1 |
| **Backpressure Controller** | Rate-limit detection, backoff/retry, concurrency adaptation | 1 |
| **Result Aggregator** | Collect results, flush to store, compile final report | 1 |
| **State Store** | Job state, progress counters, results storage | 1 |
| **Web UI** | SPA for job submission, status, download | 1 |
| **Streaming Persister** | Checkpoint results to DO Spaces | 2 |
| **Webhook Notifier** | Job completion callbacks with HMAC auth | 2 |

### Alternate Approaches — Key Decisions

#### 1. Concurrency Model

| Approach | Pros | Cons |
|----------|------|------|
| **asyncio.Semaphore (preferred ✓)** | Native to asyncio, zero overhead, adaptive resize possible | Single-process bound |
| Thread pool + queue | Familiar pattern, easy to reason about | GIL contention, higher memory per worker |
| Celery distributed workers | Horizontal scale, process isolation | Operational complexity, Redis/RabbitMQ dependency |

**Decision**: asyncio.Semaphore — simplest path to a working POC that fully exploits async I/O. Can evolve to distributed workers later without architectural changes since the ChunkDispatcher interface is decoupled.

#### 2. File Parsing Strategy

| Approach | Pros | Cons |
|----------|------|------|
| **ijson streaming parser (preferred ✓)** | O(1) memory regardless of file size | Slightly more complex iteration logic |
| json.load() full parse | Simple, fast for small files | OOM at 500K items (~2GB+ RAM) |
| Line-delimited JSON (JSONL) | Natural streaming, simple | Requires input format change |

**Decision**: ijson for streaming parse — essential requirement for 500K-item files. Falls back gracefully to json.load() for files under a threshold (e.g., 10MB).

#### 3. State Storage

| Approach | Pros | Cons |
|----------|------|------|
| **In-memory dict + periodic flush (preferred ✓)** | Zero latency, simple, no external deps | Lost on crash (Phase 2 solves) |
| SQLite | Durable, queryable | Write contention under high concurrency |
| Redis | Fast, shared state for multi-process | External dependency, operational cost |

**Decision**: In-memory dict for Phase 1 — minimal latency, no external dependencies. Phase 2 adds DO Spaces persistence for crash recovery.

#### 4. HTTP Client

| Approach | Pros | Cons |
|----------|------|------|
| **httpx async client (preferred ✓)** | Native asyncio, connection pooling, HTTP/2 | Slightly newer ecosystem |
| aiohttp | Mature, battle-tested | API less ergonomic, larger surface |

**Decision**: httpx — clean async API, built-in connection pooling, aligns with modern FastAPI ecosystem.

### Inter-Component Communication

All communication is in-process via direct async function calls and shared references to the State Store. No message queues or IPC needed for Phase 1. Components interact through well-defined interfaces that could be extracted to service boundaries later.

### Extensibility: Phase 1 → Phase 2

Phase 1 components are designed with extension points so Phase 2 features attach via subscription/registration rather than modification.

**Event-driven extension points**: Result Aggregator emits a `chunk_completed` event after each flush; the Streaming Persister (Phase 2) subscribes to checkpoint that chunk to DO Spaces. Job Manager emits a `job_state_transition` event (`queued → processing → completed/failed`); the Webhook Notifier (Phase 2) subscribes to fire callbacks. Neither core component's logic changes — they only gain an optional listener registry.

**Storage abstraction**: The State Store is accessed only through its interface (`create_job`, `update_progress`, `flush_results`, `get_results`, `transition_state`). Job Manager, Chunk Dispatcher, and Result Aggregator depend on this interface, not a concrete implementation. Phase 2 can swap in a DO Spaces-aware or hybrid (in-memory + async write-through) implementation without touching any caller.

**Configuration-driven activation**: Phase 2 features are gated by flags (`ENABLE_STREAMING_PERSISTENCE`, `ENABLE_WEBHOOKS`). A single startup registration point wires up listeners only when enabled — no conditional branches inside core components. With both flags off, Phase 1 behavior is unchanged.

```mermaid
graph LR
    RA[Result Aggregator] -->|chunk_completed event| SP[Streaming Persister<br/>Phase 2, optional listener]
    JM[Job Manager] -->|job_state_transition event| WN[Webhook Notifier<br/>Phase 2, optional listener]
    JM --> SS_IF[State Store interface]
    CD[Chunk Dispatcher] --> SS_IF
    RA --> SS_IF
    SS_IF -.->|swappable impl| SS_Mem[In-memory]
    SS_IF -.->|swappable impl| SS_Hybrid[Hybrid: memory + DO Spaces]
```

| Phase 2 Feature | Extension Point Used | Phase 1 Component Touched |
|---|---|---|
| Streaming Persistence | `chunk_completed` event subscription | None — registration only |
| Webhook Notification | `job_state_transition` event subscription | None — registration only |
| Crash-recovery resume | State Store interface swap (hybrid impl) | None — callers use the same interface |

---

## Core Challenges

### 1. Rate Limiting (Backpressure)

**Problem**: LLM endpoints return HTTP 429 under parallel load. Naive retries cause thundering herd. Fixed concurrency wastes throughput during non-throttled periods.

**Solution**: Exponential backoff with jitter per-request + global concurrency reduction. When multiple workers hit 429 simultaneously, the semaphore limit is reduced adaptively. When 429s stop, concurrency ramps back up gradually.

### 2. Memory Management

**Problem**: 500K items × ~2KB each = ~1GB in memory. Loading results + source data simultaneously doubles that. Full-array parsing is infeasible.

**Solution**: Streaming input via ijson (never hold full array). Chunked dispatch (only active chunk + 1 prefetch in memory). Periodic result flushing to State Store (every N items). Configurable memory ceiling with dispatch pause.

### 3. Concurrency Control

**Problem**: Need maximum throughput without exceeding rate limits or exhausting connections. Static concurrency is either too conservative or too aggressive.

**Solution**: Adaptive semaphore — starts at configured max, reduces on 429 detection, recovers over time. Provides both upper bound (safety) and dynamic optimization (throughput).

### 4. Partial Failure Isolation

**Problem**: One bad item (malformed input, persistent 5xx) must not poison the entire batch. Errors must be tracked with full context for debugging.

**Solution**: Each item is processed independently. Errors are caught, recorded with item index + error detail, and processing continues. Final report separates successes from failures.

---

## Low-Level Design (LLD)

### Component Interfaces

#### FastAPI Server

```
POST /jobs
  Input: { file_path: str, callback_url?: str }
  Output: { job_id: UUID, status: "queued" }
  Side-effect: enqueues background task

GET /jobs/{id}/status
  Output: { job_id, status, total, completed, failed, pending, created_at, completed_at? }

GET /jobs/{id}/download
  Precondition: job.status == "completed"
  Output: { results: [...], errors: [...], metadata: {...} }
```

#### Job Manager

```
create_job(file_path, callback_url?) → Job_ID
  - Validates file existence and basic structure (first bytes)
  - Stores job record in State Store
  - Spawns background task via asyncio.create_task

run_job(job_id)
  - Transitions state: queued → processing
  - Delegates to ChunkDispatcher
  - On completion: transitions state → completed, triggers webhook if registered
```

#### Chunk Dispatcher

```
dispatch(job_id, file_path, chunk_size, worker_pool) → AsyncGenerator[ChunkResult]
  - Opens streaming parser (ijson)
  - Yields chunks of chunk_size items
  - Maintains prefetch buffer (max 1 chunk ahead)
  - Pauses dispatch when memory ceiling approached
  - Submits each chunk to WorkerPool
```

#### Worker Pool

```
init(max_concurrency, backpressure_controller)

process_chunk(chunk: List[PromptItem]) → ChunkResult
  - Acquires semaphore slots for each item
  - Invokes backpressure_controller.execute(item) for each
  - Collects results/errors
  - Returns ChunkResult(successes, failures)

current_concurrency → int
adjust_concurrency(new_limit)
```

#### Backpressure Controller

```
init(base_delay=1.0, max_delay=60.0, max_retries=5, jitter_factor=0.25)

execute(prompt_item) → InferenceResult | FailureRecord
  - Calls LLM endpoint
  - On 429: compute delay, sleep, retry (up to max_retries)
  - On consecutive 429s: signal worker_pool.reduce_concurrency()
  - On 5xx after retries: return FailureRecord
  - On success: signal recovery if previously throttled

compute_delay(attempt) → float
  - delay = min(base_delay * 2^attempt, max_delay)
  - jitter = random(0, jitter_factor * delay)
  - return delay + jitter
```

#### Result Aggregator

```
init(flush_interval=100)

collect(job_id, item_index, result: Success | Failure)
  - Buffers result in memory
  - On buffer reaching flush_interval: flush to State Store

finalize(job_id) → StructuredReport
  - Flushes remaining buffer
  - Compiles final report { results, errors, metadata }
```

#### State Store

```
create_job(job_id, total_items, file_path) → JobRecord
get_job(job_id) → JobRecord | None
update_progress(job_id, completed_delta, failed_delta)
flush_results(job_id, results_batch)
get_results(job_id) → StructuredReport
transition_state(job_id, new_state)
```

---

### Data Models

```
JobRecord:
  job_id: UUID
  file_path: str
  status: enum(queued, processing, completed, failed)
  total_items: int
  completed_items: int
  failed_items: int
  pending_items: int  # computed: total - completed - failed
  created_at: datetime
  completed_at: datetime | None
  callback_url: str | None

PromptItem:
  index: int
  prompt: str
  model: str  # default: "meta-llama-3-8b-instruct"
  parameters: dict  # temperature, max_tokens, etc.

InferenceResult:
  item_index: int
  response: str
  model: str
  latency_ms: float
  token_count: int

FailureRecord:
  item_index: int
  error_type: enum(rate_limit_exhausted, server_error, validation_error, timeout)
  http_status: int | None
  message: str
  attempts: int

ChunkResult:
  chunk_index: int
  successes: List[InferenceResult]
  failures: List[FailureRecord]

StructuredReport:
  job_id: UUID
  metadata: { total, completed, failed, duration_s, model }
  results: List[InferenceResult]
  errors: List[FailureRecord]

BackpressureState:
  current_concurrency: int
  max_concurrency: int
  consecutive_429_count: int
  last_throttle_time: datetime | None
  recovery_rate: float  # concurrency slots recovered per second
```

---

### Project Structure

```
app/
├── __init__.py
├── main.py                  # FastAPI app instance, startup, static mount
├── config.py                # Settings/constants (CHUNK_SIZE, MAX_CONCURRENCY, etc.)
├── routers/
│   ├── __init__.py
│   ├── health.py            # GET /health
│   └── jobs.py               # POST /jobs, GET /jobs/{id}/status, GET /jobs/{id}/download, GET /jobs
├── models/
│   ├── __init__.py
│   ├── enums.py              # JobStatus, ErrorType
│   ├── job.py                 # JobRecord
│   ├── prompt.py              # PromptItem
│   └── results.py             # InferenceResult, FailureRecord, ChunkResult, StructuredReport, BackpressureState
├── services/
│   ├── __init__.py
│   ├── state_store.py         # StateStore
│   ├── backpressure.py        # compute_delay, BackpressureController
│   ├── parser.py               # stream_prompt_items
│   ├── dispatcher.py           # chunk_stream, memory-aware dispatch
│   ├── worker_pool.py          # WorkerPool
│   ├── aggregator.py           # ResultAggregator
│   └── job_manager.py          # JobManager
├── static/                    # Web UI SPA (Phase 1, later task)
├── tests/
requirements.txt                # Pinned runtime + dev dependencies
.env.example                    # Example environment variables for config.py Settings
```

Routers depend only on services; services depend on models and config; models have no internal dependencies. This layering keeps imports strictly downward (routers → services → models/config), avoiding circular imports.

---

### Algorithm Deep Dives

#### A. Concurrency Control — Adaptive Semaphore

**Mechanism**: A standard asyncio.Semaphore with a dynamically adjustable limit.

```
State:
  max_slots = CONFIGURED_MAX (e.g., 50)
  current_slots = max_slots
  semaphore = asyncio.Semaphore(current_slots)
  throttle_count = 0
  last_recovery = now()

On acquire:
  await semaphore.acquire()

On release:
  semaphore.release()

On 429 detected (called by BackpressureController):
  throttle_count += 1
  if throttle_count >= THRESHOLD (e.g., 3 within 5 seconds):
    new_limit = max(current_slots * 0.5, MIN_CONCURRENCY)  # halve
    reduce_semaphore(new_limit)
    throttle_count = 0

On recovery (no 429 for RECOVERY_WINDOW seconds):
  if current_slots < max_slots:
    new_limit = min(current_slots + RECOVERY_STEP, max_slots)
    expand_semaphore(new_limit)

reduce_semaphore(new_limit):
  # Don't cancel in-flight tasks; just stop issuing new ones
  # Achieved by not releasing slots back until count drops
  current_slots = new_limit
  # Drain excess: acquire without release for (old - new) slots

expand_semaphore(new_limit):
  delta = new_limit - current_slots
  current_slots = new_limit
  for i in range(delta):
    semaphore.release()  # add slots back
```

**Key insight**: Reduction is aggressive (halve), recovery is gradual (linear ramp). This prevents oscillation while maximizing throughput during stable periods.

#### B. Backpressure Algorithm — Exponential Backoff + Jitter + Global Signal

```
Parameters:
  BASE_DELAY = 1.0s
  MAX_DELAY = 60.0s
  MAX_RETRIES = 5
  JITTER_FACTOR = 0.25

execute(item):
  for attempt in 0..MAX_RETRIES:
    response = await http_client.post(endpoint, payload=item)
    
    if response.status == 200:
      if attempt > 0:
        signal_recovery()  # was throttled, now recovering
      return parse_success(response)
    
    if response.status == 429:
      signal_throttle()  # inform adaptive semaphore
      delay = compute_delay(attempt)
      await sleep(delay)
      continue
    
    if response.status >= 500:
      delay = compute_delay(attempt)
      await sleep(delay)
      continue
    
    # 4xx (not 429) = permanent failure, no retry
    return FailureRecord(item, response.status, response.body)
  
  return FailureRecord(item, "max_retries_exhausted", last_status)

compute_delay(attempt):
  base = min(BASE_DELAY * (2 ** attempt), MAX_DELAY)
  jitter = random.uniform(0, JITTER_FACTOR * base)
  return base + jitter

Delay progression (without jitter):
  attempt 0: 1s
  attempt 1: 2s
  attempt 2: 4s
  attempt 3: 8s
  attempt 4: 16s
```

**Anti-thundering-herd**: Jitter ensures that workers hitting 429 simultaneously don't all retry at the same instant. Combined with global concurrency reduction, the system quickly settles to a sustainable throughput level.

#### C. Streaming / Memory Management — 500K Item Strategy

```
Memory Budget Model:
  Item size (avg): ~2KB (prompt + metadata)
  Chunk size: 500 items = ~1MB per chunk
  Active chunks: 2 (current processing + 1 prefetch) = ~2MB
  Result buffer: 100 items before flush = ~200KB
  Overhead (httpx connections, etc.): ~50MB
  
  Total steady-state: < 100MB for 500K item file

Streaming Pipeline:
  
  file_stream = ijson.items(open(file_path, 'rb'), 'item')
  # ijson yields one item at a time — O(1) memory for parsing

  prefetch_buffer = asyncio.Queue(maxsize=2)
  # At most 2 chunks buffered: one being processed, one prefetched

  Dispatcher loop:
    chunk = []
    for item in file_stream:
      chunk.append(item)
      if len(chunk) == CHUNK_SIZE:
        await prefetch_buffer.put(chunk)  # blocks if 2 already queued
        chunk = []
    if chunk:
      await prefetch_buffer.put(chunk)  # final partial chunk

  Consumer loop:
    while not done:
      chunk = await prefetch_buffer.get()
      results = await worker_pool.process_chunk(chunk)
      result_aggregator.collect_batch(results)
      del chunk  # explicit deref for GC

Memory Ceiling Enforcement:
  if get_process_memory() > MEMORY_CEILING * 0.9:
    pause chunk dispatch (stop putting to prefetch_buffer)
    await asyncio.sleep(1)  # let flushes complete
    resume when memory drops below 0.8 * MEMORY_CEILING
```

**Key guarantees**:
- Never holds full file in memory (ijson streaming)
- At most 2 chunks + 1 result buffer in working memory
- Backpressure from queue.put() naturally throttles the parser
- Periodic flush prevents result accumulation

#### D. LLM Endpoint Selection / Routing

```
Configuration:
  endpoints:
    - name: "meta-llama-3-8b-instruct"
      url: "https://api.together.xyz/v1/chat/completions"
      priority: 1  # default, cost-efficient
      rate_limit: 100 req/s
    - name: "fallback-endpoint"
      url: "..."
      priority: 2
      rate_limit: 50 req/s

Routing Logic:
  select_endpoint(item):
    # Use model specified in item, or fall back to default
    model = item.model or DEFAULT_MODEL
    endpoint = endpoint_registry.get(model)
    
    if endpoint.is_healthy():
      return endpoint
    
    # If primary is unhealthy (sustained 5xx), try fallback
    return endpoint_registry.get_next_priority(model)

Health Tracking:
  Each endpoint maintains:
    - error_rate (sliding window, last 60s)
    - avg_latency (sliding window)
    - circuit_state: closed | open | half-open
  
  Circuit breaker trips at > 50% error rate over 30s window
  Half-open: allow 1 probe request per 10s
  Closed: resume normal traffic
```

For the POC, routing is simple: single configured endpoint with circuit breaker as a safety net. Multi-endpoint routing is an extension point.

---

## Phase 2 — HLD Only

### Streaming State Persistence (Requirement 8)

```mermaid
graph LR
    subgraph "Core Engine"
        RA[Result Aggregator]
    end

    subgraph "Persistence Layer"
        SP[Streaming Persister]
        CB[Checkpoint Buffer]
    end

    subgraph "DigitalOcean Spaces"
        Bucket["Bucket: batch-results"]
        ObjA["/{job_id}/chunk_000.json"]
        ObjB["/{job_id}/chunk_001.json"]
        ObjC["/{job_id}/manifest.json"]
    end

    RA -->|"on chunk complete"| SP
    SP --> CB
    CB -->|"async upload"| Bucket
    Bucket --> ObjA
    Bucket --> ObjB
    Bucket --> ObjC
```

**Component Roles**:

| Component | Role |
|-----------|------|
| **Streaming Persister** | Listens for chunk completion events, serializes chunk results, manages upload lifecycle |
| **Checkpoint Buffer** | Batches small writes, handles retry on upload failure (3 attempts, exponential backoff) |
| **Manifest** | JSON file tracking which chunks are persisted, used for crash recovery resume |

**Recovery Flow**:
1. On restart, Job Manager checks DO Spaces for partial manifests
2. Reads manifest to determine last persisted chunk index
3. Resumes file streaming from chunk N+1
4. Merges persisted results with new results at finalization

**Object Key Schema**: `s3://{bucket}/{job_id}/chunk_{index:04d}.json`  
**Manifest Key**: `s3://{bucket}/{job_id}/manifest.json`

---

### Webhook Notification (Requirement 9)

```mermaid
sequenceDiagram
    participant JM as Job Manager
    participant WN as Webhook Notifier
    participant Q as Retry Queue
    participant Ext as External Receiver

    JM->>WN: notify(job_id, status, counters, callback_url)
    WN->>WN: compute HMAC-SHA256 signature
    WN->>Ext: POST callback_url {job_id, status, counters}
    
    alt 2xx Success
        Ext-->>WN: 200 OK
        WN->>JM: notification delivered
    else Failure
        Ext-->>WN: 5xx / timeout
        WN->>Q: enqueue retry (attempt 1)
        Q->>WN: dequeue after backoff
        WN->>Ext: retry POST
        Note over Q: Max 3 retries with exponential backoff
    end
```

**Component Roles**:

| Component | Role |
|-----------|------|
| **Webhook Notifier** | Constructs payload, computes HMAC signature, dispatches HTTP POST |
| **Retry Queue** | In-memory queue with delay-based retry scheduling (3 attempts, exponential backoff) |
| **HMAC Signer** | Signs payload with shared secret, attaches `X-Signature-256` header |

**Payload Schema**:
```
{
  "job_id": UUID,
  "status": "completed" | "failed",
  "total": int,
  "completed": int,
  "failed": int,
  "duration_seconds": float,
  "download_url": "/jobs/{id}/download"
}
```

**Security**: Receiver verifies HMAC-SHA256 of raw body against shared secret configured at job submission time.

---


## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: Chunking Preserves All Items

*For any* array of prompt items and *any* valid chunk size, partitioning the array into chunks SHALL produce a sequence of chunks where: (a) concatenating all chunks in order yields the original array, (b) every chunk except possibly the last has exactly `chunk_size` items, and (c) no item is duplicated or omitted.

**Validates: Requirements 2.1**

### Property 2: Concurrency Bound Invariant

*For any* workload of N tasks submitted to the Worker Pool with a configured maximum concurrency of M, the number of simultaneously active tasks SHALL never exceed M at any point during execution.

**Validates: Requirements 2.2**

### Property 3: Progress Counter Invariant

*For any* job with T total items, at every observable state during processing, `completed + failed + pending == T` SHALL hold, where `pending = T - completed - failed`.

**Validates: Requirements 2.4**

### Property 4: Backoff Delay Correctness

*For any* attempt number `n` (0 ≤ n < max_retries), the computed backoff delay SHALL satisfy: (a) the base delay component equals `min(BASE_DELAY × 2^n, MAX_DELAY)`, (b) the jitter component is in `[0, 0.25 × base]`, (c) the total delay is `base + jitter`, and (d) the base component is monotonically non-decreasing with respect to `n`.

**Validates: Requirements 3.1, 3.2, 3.3**

### Property 5: Adaptive Concurrency Reduction

*For any* sequence of throttle signals (429 detections) exceeding the threshold count within the detection window, the Worker Pool's effective concurrency SHALL be strictly less than its value before the throttle signals, and SHALL never drop below a configured minimum.

**Validates: Requirements 3.5**

### Property 6: Failure Isolation

*For any* batch containing a mix of valid and invalid/failing items, all valid items SHALL be processed to completion and appear in the success results, regardless of how many other items fail. No single item's failure SHALL prevent processing of any other item.

**Validates: Requirements 4.1, 4.2**

### Property 7: Report Completeness

*For any* completed job with T total items, the structured report SHALL satisfy: (a) `len(results) + len(errors) == T`, (b) every entry in the error manifest contains: item_index, error_type, http_status (if applicable), and error_message, and (c) no item index appears in both results and errors.

**Validates: Requirements 4.3, 4.4**

### Property 8: File Validation Correctness

*For any* JSON input, the validator SHALL: (a) accept inputs that are valid JSON arrays containing at least one well-formed Prompt_Item, and (b) reject inputs that are not valid JSON (returning 422 with parse location), not arrays, or empty arrays — with no false acceptances of invalid input and no false rejections of valid input.

**Validates: Requirements 1.1, 1.4, 1.5**

### Property 9: Result Flush Interval

*For any* sequence of N collected results with a configured flush interval of F, the number of flush operations to the State Store SHALL equal `floor(N / F)` during processing (with a final flush at job completion for remaining items), and no more than F items SHALL accumulate in memory between flushes.

**Validates: Requirements 7.2**

---

## Error Handling

### Error Classification

| Error Source | HTTP Status | Behavior | Recovery |
|---|---|---|---|
| File not found | 404 | Immediate rejection | None — client resubmits with correct path |
| Malformed JSON | 422 | Immediate rejection with location | None — client fixes input |
| Empty array | 422 | Immediate rejection | None — client provides valid batch |
| LLM 429 (rate limit) | N/A (internal) | Exponential backoff + retry | Automatic up to max_retries |
| LLM 5xx (server error) | N/A (internal) | Backoff + retry | Automatic up to max_retries, then mark failed |
| LLM 4xx (client error, not 429) | N/A (internal) | No retry, mark failed | None — item has permanent error |
| Item validation failure | N/A (internal) | Skip inference, record error | None — item is malformed |
| Memory ceiling reached | N/A (internal) | Pause dispatch | Automatic resume when memory drops |
| Job not found (status/download) | 404 | Return error response | None — client uses valid ID |
| Download before completion | 409 | Return conflict | Client polls until completed |

### Error Propagation Strategy

1. **API layer errors** (validation, not found) — returned immediately as HTTP responses, no background task created.
2. **Item-level errors** — caught per-item, recorded in FailureRecord, processing continues. Never propagate up to job level.
3. **System-level errors** (unexpected exceptions in worker) — caught by worker wrapper, recorded as internal_error type in FailureRecord, item marked failed.
4. **Resource errors** (memory ceiling, connection pool exhaustion) — handled via backpressure mechanisms (pause dispatch, reduce concurrency). No items are lost.

### Graceful Degradation

- If all items in a batch fail, job transitions to `failed` state (not `completed`). Report still contains full error manifest.
- If the inference endpoint is completely unreachable (circuit breaker open), new items queue up until circuit enters half-open state. If recovery doesn't happen within a timeout, remaining items are marked failed and job completes with partial results.

---

## Testing Strategy

### Testing Approach

**Dual testing strategy**: Unit tests for specific examples and integration points + Property-based tests for universal invariants across generated inputs.

### Property-Based Testing

**Library**: [Hypothesis](https://hypothesis.readthedocs.io/) — the standard Python PBT library.

**Configuration**:
- Minimum 100 iterations per property test
- Each test references its design property via tag comment
- Tag format: `# Feature: async-batch-processor, Property N: <title>`

**Properties to implement**:
1. Chunking preserves all items — generate random lists + chunk sizes
2. Concurrency bound invariant — generate random task counts + limits, simulate with mock workers
3. Progress counter invariant — generate random event sequences
4. Backoff delay correctness — generate random attempt numbers, verify bounds
5. Adaptive concurrency reduction — generate throttle signal sequences
6. Failure isolation — generate batches with random valid/invalid mixes
7. Report completeness — generate random success/failure result sets
8. File validation correctness — generate valid/invalid JSON inputs via Hypothesis strategies
9. Result flush interval — generate random result counts + flush intervals

### Unit Tests (Example-Based)

- File not found → 404
- Empty array → 422
- Download before completion → 409
- Non-existent job ID → 404
- Completion timestamp recorded on state transition
- Default model is meta-llama-3-8b-instruct
- Max retries exceeded marks item as failed

### Integration Tests

- End-to-end: submit batch → poll status → download results
- Background processing doesn't block HTTP response
- Web UI serves at root path
- Large batch (10K items) completes without memory issues
- Concurrent job submissions handled correctly

### Test Infrastructure

- **Mocking**: httpx responses mocked via `respx` or `pytest-httpx` for deterministic LLM endpoint simulation
- **Coverage threshold**: 80% minimum (enforced by CI)
- **Linting**: ruff
- **Type checking**: mypy
- **Test runner**: pytest with pytest-asyncio for async tests
