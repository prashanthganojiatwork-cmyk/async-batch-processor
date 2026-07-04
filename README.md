# Async Batch Processor

An asynchronous batch evaluation engine built with **Python + FastAPI**. It ingests a local
JSON file containing an array of prompt items, immediately returns a Job ID, then fans out
inference calls across a bounded async worker pool — handling upstream rate-limiting with
exponential backoff/jitter, isolating per-item failures, and aggregating results into a
structured report retrievable via REST API. A lightweight static Web UI is served alongside
the API for interactive use.

See `Idea.md` for the original brief, `.kiro/specs/async-batch-processor/requirements.md`
and `design.md` for the full requirements/design, and `docs/phase2_extensions.md` for the
Phase 2 (HLD-only) extensions: streaming persistence to DigitalOcean Spaces and webhook
notifications.

## Quickstart

### Prerequisites

- Python 3.9+

### Install

```bash
pip install -e ".[dev]"
```

### Configure

The worker pool calls an external LLM inference endpoint using the OpenAI-compatible Chat
Completions request/response schema (`{"model", "messages": [...]}` in, `choices[0].message.content`
out). This is the same schema used by OpenAI, Together AI, DigitalOcean's Gradient AI
Platform serverless inference endpoints, and most other providers — so pointing this at
DigitalOcean (or swapping providers generally) is just a matter of setting the two env vars
below to DO's endpoint URL and API key; no code changes needed.

Point it at your endpoint and credentials via environment variables (the endpoint defaults
to a Together AI-style placeholder URL, and the API key defaults to empty — no auth header
sent — which works fine against unauthenticated mocks/local endpoints; see `app/config.py`):

```bash
export INFERENCE_ENDPOINT_URL="https://your-inference-endpoint/v1/chat/completions"
export INFERENCE_API_KEY="your-api-key"
```

### Run

```bash
uvicorn app.main:app --reload
```

The API is now available at `http://localhost:8000`, and the Web UI is served at
`http://localhost:8000/` (see [Web UI](#web-ui) below).

### Submit the sample batch

The repo ships with `sample_batch.json` — 1,000 generated `PromptItem` records — at the
repository root (see `scripts/generate_sample_batch.py` for the generator).

```bash
curl -X POST localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"file_path": "sample_batch.json"}'
```

Response:

```json
{ "job_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6", "status": "queued" }
```

### Poll status

```bash
curl localhost:8000/jobs/3fa85f64-5717-4562-b3fc-2c963f66afa6/status
```

```json
{
  "job_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "status": "processing",
  "total": 1000,
  "completed": 340,
  "failed": 2,
  "pending": 658,
  "created_at": "2024-01-01T12:00:00Z",
  "completed_at": null
}
```

### Download the report

Once `status` is `"completed"` (or `"failed"`):

```bash
curl localhost:8000/jobs/3fa85f64-5717-4562-b3fc-2c963f66afa6/download
```

## Web UI

A single-page app (plain HTML/CSS/JS, see `static/`) is served from the FastAPI backend at
the root path `/`. It lets you submit a `file_path`, see the list of jobs with live status
(polling every 3 seconds while queued/processing), and download completed results — no
`curl` required.

## API Documentation

All endpoints are implemented in `app/routers/jobs.py`. Request/response bodies are
validated Pydantic models.

### `POST /jobs`

Submit a new batch job for processing. Validates the file eagerly (synchronously) before
returning; the actual inference work runs as a background task so this call does not block.

**Request body**

| Field | Type | Required | Description |
|---|---|---|---|
| `file_path` | `string` | yes | Path to a local JSON file containing an array of prompt items |
| `callback_url` | `string` | no | Reserved for Phase 2 webhook notification (Requirement 9); stored but not yet delivered in Phase 1 |

```json
{ "file_path": "sample_batch.json", "callback_url": null }
```

**Response — `202 Accepted`**

```json
{ "job_id": "<uuid>", "status": "queued" }
```

**Error responses**

| Status | Condition |
|---|---|
| `404` | `file_path` does not exist |
| `422` | File contents are not valid JSON (includes parse error location) |
| `422` | File is a valid JSON array but contains zero items |

### `GET /jobs/{id}/status`

Return current job state and progress counters.

**Response — `200 OK`**

```json
{
  "job_id": "<uuid>",
  "status": "queued | processing | completed | failed",
  "total": 1000,
  "completed": 998,
  "failed": 2,
  "pending": 0,
  "created_at": "2024-01-01T12:00:00Z",
  "completed_at": "2024-01-01T12:05:30Z"
}
```

`pending` is always `total - completed - failed`. `completed_at` is `null` until the job
reaches a terminal state.

**Error responses**

| Status | Condition |
|---|---|
| `404` | `id` is not a valid UUID, or does not correspond to a known job |

### `GET /jobs/{id}/download`

Return the full structured report for a job that has finished processing (successfully or
not).

**Response — `200 OK`** (`StructuredReport`)

```json
{
  "job_id": "<uuid>",
  "metadata": { "total": 1000, "completed": 998, "failed": 2, "duration_s": 330.4, "model": "meta-llama-3-8b-instruct" },
  "results": [
    { "item_index": 0, "response": "...", "model": "meta-llama-3-8b-instruct", "latency_ms": 812.3, "token_count": 128 }
  ],
  "errors": [
    { "item_index": 57, "error_type": "rate_limit_exhausted", "http_status": 429, "message": "max retries exceeded", "attempts": 5 }
  ]
}
```

`error_type` is one of: `rate_limit_exhausted`, `server_error`, `validation_error`,
`timeout`, `internal_error` (see `app/models/enums.py`).

**Error responses**

| Status | Condition |
|---|---|
| `404` | `id` is not a valid UUID, or does not correspond to a known job |
| `409` | Job exists but is still `queued` or `processing` |

### `GET /jobs`

List all jobs with status and progress counters (used by the Web UI job list).

**Response — `200 OK`**

```json
[
  {
    "job_id": "<uuid>",
    "status": "completed",
    "total": 1000,
    "completed": 998,
    "failed": 2,
    "pending": 0,
    "created_at": "2024-01-01T12:00:00Z",
    "completed_at": "2024-01-01T12:05:30Z"
  }
]
```

## Architecture

```
 Ingestion              Scatter Pool                  Backpressure              Gather
┌────────────┐   ┌───────────────────────┐   ┌───────────────────────┐   ┌──────────────────┐
│ File Parser │──▶│ Chunk Dispatcher      │──▶│ Backpressure          │──▶│ Result Aggregator│
│ (ijson      │   │ (chunk_size items,    │   │ Controller            │   │ (buffer + flush   │
│  streaming) │   │  1-chunk prefetch)    │   │ (429 backoff+jitter,  │   │  every N items)   │
└────────────┘   │        │              │   │  adaptive semaphore)  │   └────────┬─────────┘
                  │        ▼              │   └───────────┬───────────┘            │
                  │  Worker Pool          │◀──────────────┘                        ▼
                  │  (bounded concurrency,│         ▲                     ┌──────────────────┐
                  │   asyncio.Semaphore)  │─────────┘ 429 / recover       │  State Store       │
                  └───────────────────────┘   signals                    │ (job status,       │
                                                                          │  progress counters, │
                                                                          │  structured report) │
                                                                          └──────────────────┘
```

Or, as a mermaid diagram (same flow, reusable in tools that render mermaid):

```mermaid
graph LR
    A[File Parser<br/>ijson streaming] --> B[Chunk Dispatcher<br/>chunk_size + 1 prefetch]
    B --> C[Worker Pool<br/>bounded semaphore]
    C --> D[Backpressure Controller<br/>429 backoff + jitter]
    D -->|reduce/recover concurrency| C
    C --> E[Result Aggregator<br/>buffer + periodic flush]
    E --> F[State Store<br/>status, counters, report]
```

Flow: a request hits `POST /jobs`, the Job Manager validates and hands the file to the
**Chunk Dispatcher**, which streams items via `ijson` and groups them into chunks. Each
chunk is submitted to the **Worker Pool**, which invokes the **Backpressure Controller**
for every item under a bounded concurrency limit. The controller retries 429s with
exponential backoff + jitter and signals the pool to reduce/recover concurrency. Successes
and failures flow into the **Result Aggregator**, which buffers and periodically flushes
to the **State Store**, which backs the status/download endpoints.

See `.kiro/specs/async-batch-processor/design.md` for the full sequence diagram and
low-level algorithm details (adaptive semaphore, backoff formula, memory ceiling logic).

## Scaling and Memory Management (up to 500,000 items)

The engine is designed to process batches far larger than fit comfortably in memory as a
single parsed array:

- **Streaming parse (`ijson`)** — `app/services/parser.py` streams items one at a time
  instead of calling `json.load()` on the whole file, so parsing memory is O(1) regardless
  of file size (falls back to `json.load()` only for small files under a size threshold).
- **Chunked dispatch with prefetch limit** — `app/services/dispatcher.py` groups the
  stream into `CHUNK_SIZE` (default 500) item chunks, and the working set is bounded to
  the chunk currently being processed plus at most one prefetched chunk — never the full
  array.
- **Memory-aware pause/resume** — the dispatcher tracks process memory and pauses handing
  out new chunks once usage crosses `MEMORY_CEILING * 0.9` (default ceiling: 512MB),
  resuming once usage drops back below `0.8 * MEMORY_CEILING`. This gives an explicit
  safety valve for pathological item sizes or a slow-draining pipeline.
- **Bounded worker concurrency** — the Worker Pool enforces `MAX_CONCURRENCY` (default 50)
  simultaneously in-flight inference calls via an adaptive `asyncio.Semaphore`, which also
  halves on sustained 429s and ramps back up gradually — this caps both memory (in-flight
  request/response buffers) and load on the inference endpoint at the same time.
- **Periodic result flushing** — the Result Aggregator buffers at most `FLUSH_INTERVAL`
  (default 100) results before flushing to the State Store, so completed results don't
  accumulate unbounded in memory over a long-running job.

Together, these keep steady-state memory in the tens-of-MB range independent of total item
count (see the memory budget model in design.md's Algorithm C), which is what makes
500,000-item batches feasible on a modest single process/container.

**Known Phase 1 limitation**: the current implementation makes a double pass over the
input file — once to compute `total_items` up front (recorded in `JobRecord.total_items`
at job creation) and once to actually stream and process items during the background task.
For very large files this roughly doubles I/O and parse time. This is an accepted POC
tradeoff — it keeps the streaming item processor and its correctness properties simple, and
disk I/O for a re-read is cheap relative to network-bound inference latency. Phase 2 (or a
later Phase 1 refinement) could eliminate this by deferring the total-count contract to a
best-effort/streaming update as items are discovered, rather than requiring it upfront.

## Beyond Phase 1

- **Phase 2 extensions** (streaming persistence to DigitalOcean Spaces, webhook
  notifications on job completion) are documented as HLD-only in
  [`docs/phase2_extensions.md`](docs/phase2_extensions.md), along with the non-invasive
  extension hooks already present in Phase 1 code.
- **CI/CD and deployment** to DigitalOcean via GitHub Actions, Docker, and `doctl` is
  documented step by step in [`docs/deployment.md`](docs/deployment.md).
