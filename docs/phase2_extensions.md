# Phase 2 Extensions (HLD Only)

This document describes the **High-Level Design** for the two Phase 2 features
called out in `requirements.md` (Requirements 8 and 9): the **Streaming
Persister** and the **Webhook Notifier**. Per the two-phase approach, Phase 2
is HLD-only — no DO Spaces client, no webhook delivery, no retry queue is
implemented. What *does* exist in Phase 1 code is a small set of no-op
extension hooks (see "Phase 1 Extension Hooks" below) that let these features
be added later by registering listeners, without modifying
`ResultAggregator` or `JobManager` internals.

Source: `design.md` sections "Extensibility: Phase 1 → Phase 2" and
"Phase 2 — HLD Only".

## Event Subscription Model

Two events drive both Phase 2 features:

- **`chunk_completed`** — fired once a `ChunkResult` (successes + failures for
  one chunk) has been produced. The Streaming Persister (Requirement 8)
  subscribes to this to checkpoint chunk results to DO Spaces.
- **`job_state_transition`** — fired whenever a job's status changes
  (`queued → processing → completed/failed`). The Webhook Notifier
  (Requirement 9) subscribes to this to fire a callback when a job reaches a
  terminal state.

Neither event changes the behavior of the emitting component. Both are
implemented as optional listener callables passed in at construction time; if
no listener is registered, nothing fires and Phase 1 behavior is identical to
before the hooks existed.

## Configuration Flags (Planned, Not Yet Implemented)

Per design.md's "Configuration-driven activation": Phase 2 features are
intended to be gated by two settings added to `app/config.py` when Phase 2 is
built:

- `ENABLE_STREAMING_PERSISTENCE` (bool, default `False`) — when `True`, a
  startup registration step wires a `StreamingPersister.on_chunk_completed`
  listener into the pipeline.
- `ENABLE_WEBHOOKS` (bool, default `False`) — when `True`, a startup
  registration step wires a `WebhookNotifier.on_job_state_transition`
  listener into the pipeline.

With both flags off (the Phase 1 default), no listeners are registered and
core components behave exactly as in Phase 1. These flags are documented here
as the planned activation mechanism; they are not yet defined in `config.py`.

## Streaming Persister (Requirement 8)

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

| Component | Role |
|-----------|------|
| **Streaming Persister** | Listens for `chunk_completed`, serializes chunk results, manages upload lifecycle |
| **Checkpoint Buffer** | Batches small writes, retries on upload failure (3 attempts, exponential backoff) |
| **Manifest** | JSON file tracking which chunks are persisted, used for crash recovery resume |

**Object key schema**: `s3://{bucket}/{job_id}/chunk_{index:04d}.json`
**Manifest key**: `s3://{bucket}/{job_id}/manifest.json`

**Recovery flow**:
1. On restart, Job Manager checks DO Spaces for partial manifests.
2. Reads manifest to determine the last persisted chunk index.
3. Resumes file streaming from chunk N+1.
4. Merges persisted results with new results at finalization.

**Retry behavior on write failure** (Requirement 8.4): up to 3 attempts with
exponential back-off before logging the failure and continuing in
in-memory-only mode (the job is not blocked by a persistence failure).

## Webhook Notifier (Requirement 9)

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

| Component | Role |
|-----------|------|
| **Webhook Notifier** | Constructs payload, computes HMAC signature, dispatches HTTP POST |
| **Retry Queue** | In-memory queue with delay-based retry scheduling (3 attempts, exponential backoff) |
| **HMAC Signer** | Signs payload with a shared secret, attaches `X-Signature-256` header |

**Payload schema** (sent as the JSON body of the callback POST):

```json
{
  "job_id": "<uuid>",
  "status": "completed | failed",
  "total": 0,
  "completed": 0,
  "failed": 0,
  "duration_seconds": 0.0,
  "download_url": "/jobs/{id}/download"
}
```

**HMAC schema**: the raw JSON body is signed with HMAC-SHA256 using a shared
secret configured at job submission time. The signature is hex-encoded and
sent in the `X-Signature-256` request header. Receivers verify authenticity
by recomputing the HMAC over the raw request body and comparing it to the
header value.

## Phase 1 Extension Hooks (Implemented)

To keep Phase 1 → Phase 2 non-invasive, `JobManager` (see
`app/services/job_manager.py`) accepts two optional listener callables:

- `on_chunk_completed: Optional[Callable[[ChunkResult], None]]` — called with
  the `ChunkResult` immediately after each chunk finishes processing (before
  those items are handed to the aggregator). This is the concrete Phase 1
  location for the `chunk_completed` event: `JobManager` is the component
  that actually holds `ChunkResult` objects (`ResultAggregator.collect()`
  only ever sees individual `InferenceResult` / `FailureRecord` entries, never
  a whole chunk), so the hook lives here rather than in the aggregator, while
  still matching the HLD's conceptual event name and payload.
- `on_job_state_transition: Optional[Callable[[UUID, JobStatus, JobStatus], None]]`
  — called with `(job_id, old_state, new_state)` at each state transition
  (`queued → processing`, and `processing → completed`/`failed`).

Both default to `None`, in which case nothing is called and behavior is
identical to Phase 1 without the hooks. A future Phase 2 startup routine
(gated by `ENABLE_STREAMING_PERSISTENCE` / `ENABLE_WEBHOOKS`) would construct
`StreamingPersister`/`WebhookNotifier` instances and pass their handler
methods in as these callables when constructing `JobManager`.
