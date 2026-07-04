# Implementation Plan: Async Batch Processor

## Overview

This plan builds the Async Batch Processor incrementally, component by component, following the LLD in design.md: FastAPI skeleton → streaming File Parser/Chunk Dispatcher → State Store → Job Manager → Worker Pool → Backpressure Controller → Result Aggregator → API endpoints wiring → Web UI → Phase 2 (HLD-only) extensions → CI/CD → Documentation. Each task produces a coherent, testable unit of code; most tasks are independently runnable (a script or endpoint you can exercise directly), and tasks that aren't (e.g., internal data models) still form a self-contained, unit-testable piece that the next task builds on. Property-based test sub-tasks are placed immediately next to the component that implements the corresponding correctness property, not batched at the end.

## Tasks

- [x] 1. Set up project structure and core data models
  - Create project layout: `app/__init__.py`, `app/main.py`, `app/models.py`, `app/config.py`, `pyproject.toml` (or `requirements.txt`), `tests/__init__.py`
  - Add dependencies: `fastapi`, `uvicorn`, `httpx`, `ijson`, `pydantic`, `pytest`, `pytest-asyncio`, `hypothesis`, `respx`, `ruff`, `mypy`
  - In `app/models.py`, define data models from design.md: `JobRecord`, `PromptItem`, `InferenceResult`, `FailureRecord`, `ChunkResult`, `StructuredReport`, `BackpressureState` (as Pydantic models / dataclasses with enums for `status` and `error_type`)
  - In `app/config.py`, define configuration constants: `CHUNK_SIZE`, `MAX_CONCURRENCY`, `BASE_DELAY`, `MAX_DELAY`, `MAX_RETRIES`, `JITTER_FACTOR`, `FLUSH_INTERVAL`, `MEMORY_CEILING`, `DEFAULT_MODEL="meta-llama-3-8b-instruct"`
  - Note: this task is not independently runnable as an endpoint, but produces a self-contained, importable module that `import app.models` / `import app.config` and `python -c "from app.models import JobRecord"` can verify
  - _Requirements: 2.5_

- [ ] 2. Build FastAPI skeleton with health check
  - [x] 2.1 Create `app/main.py` with FastAPI app instance and a `GET /health` endpoint returning `{"status": "ok"}`
    - Wire uvicorn entrypoint (`if __name__ == "__main__"`) so `uvicorn app.main:app --reload` runs the server
    - _Requirements: 1.1_
  - [ ]* 2.2 Write unit test for health endpoint
    - Use `TestClient` (or `httpx.AsyncClient` with ASGI transport) to assert `GET /health` returns 200
    - _Requirements: 1.1_

- [ ] 3. Implement sample batch file and streaming file parser
  - [x] 3.1 Create `sample_batch.json` with 1,000 sample `PromptItem` records (prompt, model, parameters)
    - Place at repository root for quickstart use
    - _Requirements: 11.1_
  - [x] 3.2 Implement `app/services/parser.py` with `stream_prompt_items(file_path) -> Iterator[PromptItem]` using `ijson.items()` for O(1)-memory streaming, falling back to `json.load()` for files under a size threshold (e.g. 10MB)
    - Raise `FileNotFoundError` if path doesn't exist; raise a custom `MalformedJSONError` (capturing parse location) on invalid JSON; raise a custom `EmptyBatchError` on an empty array
    - Runnable check: `python -m app.services.parser sample_batch.json` prints the count of parsed items
    - _Requirements: 1.1, 1.3, 1.4, 1.5, 7.1_
  - [ ]* 3.3 Write property test for file validation correctness
    - **Property 8: File Validation Correctness**
    - **Validates: Requirements 1.1, 1.4, 1.5**
    - Use Hypothesis to generate valid JSON arrays of well-formed items (must be accepted) and invalid inputs: malformed JSON, non-array JSON, empty arrays (must be rejected with correct error type)
  - [ ]* 3.4 Write unit tests for parser edge cases
    - Nonexistent file path, malformed JSON with location detail, empty array error, valid single-item array
    - _Requirements: 1.3, 1.4, 1.5_

- [ ] 4. Implement chunking logic in Chunk Dispatcher
  - [x] 4.1 Implement `app/services/dispatcher.py` with `chunk_stream(items: Iterator[PromptItem], chunk_size: int) -> Iterator[List[PromptItem]]` that partitions a streamed iterator into chunks of `chunk_size` (last chunk may be smaller)
    - Runnable check: `python -m app.services.dispatcher sample_batch.json` prints number of chunks and per-chunk sizes
    - _Requirements: 2.1_
  - [ ]* 4.2 Write property test for chunking
    - **Property 1: Chunking Preserves All Items**
    - **Validates: Requirements 2.1**
    - Use Hypothesis to generate random item lists and chunk sizes; assert concatenation of chunks equals original list, all-but-last chunk has exact `chunk_size`, no duplication/omission

- [ ] 5. Implement in-memory State Store
  - [x] 5.1 Implement `app/state_store.py` with `StateStore` class providing `create_job`, `get_job`, `update_progress(job_id, completed_delta, failed_delta)`, `flush_results(job_id, results_batch)`, `get_results(job_id)`, `transition_state(job_id, new_state)`
    - Maintain `completed_items`, `failed_items`, and computed `pending_items = total - completed - failed` per `JobRecord`
    - Record `completed_at` timestamp on transition to `completed`
    - Runnable check: a small script `python -c` creating a job, updating progress, and printing the record demonstrates state transitions
    - _Requirements: 2.4, 5.1, 5.3_
  - [ ]* 5.2 Write property test for progress counter invariant
    - **Property 3: Progress Counter Invariant**
    - **Validates: Requirements 2.4**
    - Use Hypothesis to generate random sequences of completed/failed increments and assert `completed + failed + pending == total` holds after every update
  - [ ]* 5.3 Write unit tests for State Store
    - Job creation, `get_job` on missing ID returns `None`, completion timestamp set on transition to completed
    - _Requirements: 5.1, 5.2, 5.3_

- [x] 6. Checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [ ] 7. Implement Backpressure Controller
  - [x] 7.1 Implement `app/backpressure.py` with `compute_delay(attempt, base_delay, max_delay, jitter_factor) -> float` per the formula in design.md (`base = min(base_delay * 2**attempt, max_delay)`, `jitter = random.uniform(0, jitter_factor * base)`)
    - Runnable check: `python -m app.backpressure` prints the delay progression for attempts 0-4
    - _Requirements: 3.1, 3.2, 3.3_
  - [ ]* 7.2 Write property test for backoff delay correctness
    - **Property 4: Backoff Delay Correctness**
    - **Validates: Requirements 3.1, 3.2, 3.3**
    - Use Hypothesis to generate random attempt numbers and assert base component formula, jitter bound `[0, 0.25*base]`, total = base+jitter, and base is monotonically non-decreasing in `n`
  - [x] 7.3 Implement `BackpressureController.execute(item, http_client)` async method: calls inference endpoint via injected `httpx.AsyncClient`, retries on 429/5xx with `compute_delay`, returns `InferenceResult` on success, `FailureRecord` on exhausted retries or permanent 4xx
    - Signal hooks `signal_throttle()` / `signal_recovery()` as callables passed in (to be wired to Worker Pool's adaptive semaphore in task 8)
    - _Requirements: 3.1, 3.2, 3.4_
  - [ ]* 7.4 Write unit tests for Backpressure Controller
    - Max retries exceeded marks item failed; permanent 4xx (not 429) fails without retry; success after prior 429 triggers recovery signal
    - Mock the LLM endpoint using `respx`
    - _Requirements: 3.4_

- [ ] 8. Implement Worker Pool with adaptive concurrency
  - [x] 8.1 Implement `app/worker_pool.py` with `WorkerPool` class wrapping an `asyncio.Semaphore`, exposing `current_concurrency`, `adjust_concurrency(new_limit)`, and `process_chunk(chunk, backpressure_controller, http_client) -> ChunkResult`
    - Bound simultaneous active inference calls to `current_concurrency`
    - Runnable check: `python -m app.worker_pool` with a mocked endpoint processes a small in-memory chunk and prints the `ChunkResult`
    - _Requirements: 2.2, 2.3_
  - [ ]* 8.2 Write property test for concurrency bound invariant
    - **Property 2: Concurrency Bound Invariant**
    - **Validates: Requirements 2.2**
    - Use Hypothesis to generate random task counts N and concurrency limits M with mock workers instrumented to track a shared "currently active" counter; assert the counter never exceeds M
  - [x] 8.3 Implement adaptive reduction/recovery logic per design.md Algorithm A: `signal_throttle()` halves concurrency after threshold consecutive 429s within the detection window (bounded by `MIN_CONCURRENCY`); `signal_recovery()` ramps concurrency back up linearly after a recovery window with no throttling
    - Wire these signals into `BackpressureController.execute` calls from task 7.3
    - _Requirements: 3.5_
  - [ ]* 8.4 Write property test for adaptive concurrency reduction
    - **Property 5: Adaptive Concurrency Reduction**
    - **Validates: Requirements 3.5**
    - Use Hypothesis to generate sequences of throttle signals exceeding threshold within the detection window and assert effective concurrency strictly decreases and never drops below the configured minimum
  - [ ]* 8.5 Write unit tests for Worker Pool
    - Verify `adjust_concurrency` changes effective bound; verify chunk processing isolates individual item failures (integrates with task 9)
    - _Requirements: 2.2, 2.3_

- [x] 9. Checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [ ] 10. Implement Result Aggregator with periodic flushing
  - [x] 10.1 Implement `app/services/aggregator.py` with `ResultAggregator` class: `collect(job_id, result)` buffers in memory and flushes to `StateStore` every `flush_interval` items; `finalize(job_id) -> StructuredReport` flushes remaining buffer and compiles `{results, errors, metadata}`
    - Runnable check: `python -m app.services.aggregator` simulates collecting 250 mock results with flush_interval=100 and prints number of flush calls performed
    - _Requirements: 4.3, 4.4, 7.2_
  - [ ]* 10.2 Write property test for result flush interval
    - **Property 9: Result Flush Interval**
    - **Validates: Requirements 7.2**
    - Use Hypothesis to generate random N (result count) and F (flush interval), assert flush count equals `floor(N/F)` during processing plus a final flush for remainder, and no more than F items accumulate between flushes
  - [ ]* 10.3 Write property test for failure isolation
    - **Property 6: Failure Isolation**
    - **Validates: Requirements 4.1, 4.2**
    - Use Hypothesis to generate batches with random mixes of valid/invalid/failing items processed through the aggregator; assert all valid items appear in results regardless of how many others fail
  - [ ]* 10.4 Write property test for report completeness
    - **Property 7: Report Completeness**
    - **Validates: Requirements 4.3, 4.4**
    - Use Hypothesis to generate random success/failure result sets; assert `len(results) + len(errors) == T`, every error entry has item_index/error_type/http_status/message, and no index appears in both results and errors

- [ ] 11. Implement Job Manager and wire the processing pipeline
  - [x] 11.1 Implement `app/job_manager.py` with `create_job(file_path, callback_url=None) -> Job_ID`: validates file existence (raises for 404 case), stores job record via `StateStore.create_job`, spawns `run_job` as an `asyncio.create_task`
    - `run_job(job_id)`: transitions `queued → processing`, delegates to Chunk Dispatcher → Worker Pool → Result Aggregator pipeline using `stream_prompt_items` + `chunk_stream` (limiting in-flight chunks to current + 1 prefetch per design.md Algorithm C), then transitions to `completed` (or `failed` if all items failed) via `finalize`
    - Runnable check: `python -m app.job_manager sample_batch.json` (with mocked LLM endpoint) runs a full job end-to-end and prints the final `StructuredReport` summary
    - _Requirements: 1.1, 1.2, 2.1, 2.3, 7.3_
  - [x] 11.2 Implement item-level validation error isolation: malformed/unparseable `PromptItem` entries are recorded as `FailureRecord(error_type=validation_error)` and skipped without invoking the inference endpoint
    - _Requirements: 4.2_
  - [ ]* 11.3 Write unit tests for Job Manager
    - Background processing returns immediately without blocking (mock a slow inference call and assert `create_job` returns quickly); job with all-failing items transitions to `failed`; job with mixed results transitions to `completed`
    - _Requirements: 1.2, 4.1_

- [ ] 12. Implement memory ceiling enforcement in dispatch pipeline
  - [x] 12.1 Extend `app/dispatcher.py` with a memory-aware dispatch loop: track process memory (e.g. via `resource` or `psutil`), pause putting new chunks into the prefetch queue when usage exceeds `MEMORY_CEILING * 0.9`, resume below `0.8 * MEMORY_CEILING`
    - _Requirements: 7.3, 7.4_
  - [ ]* 12.2 Write unit test simulating memory ceiling pause/resume
    - Mock the memory reader to force a pause and verify dispatch halts, then verify it resumes when the mock reports lower usage
    - _Requirements: 7.4_

- [x] 13. Checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [ ] 14. Implement REST API endpoints wiring Job Manager to FastAPI
  - [x] 14.1 Implement `POST /jobs` in `app/routers/jobs.py`: accepts `{file_path, callback_url?}`, calls `JobManager.create_job`, returns `{job_id, status: "queued"}` with HTTP 202; returns 404 for missing file, 422 for malformed JSON or empty array (delegating to parser's exceptions)
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.5_
  - [x] 14.2 Implement `GET /jobs/{id}/status` returning `{job_id, status, total, completed, failed, pending, created_at, completed_at?}`; returns 404 for unknown job ID
    - _Requirements: 5.1, 5.2_
  - [x] 14.3 Implement `GET /jobs/{id}/download` returning the full `StructuredReport` for a completed job; returns 409 if job still processing, 404 if job ID unknown
    - _Requirements: 6.1, 6.2, 6.3_
  - [x] 14.4 Implement `GET /jobs` listing all jobs with status and progress counters (supports Web UI job list)
    - _Requirements: 12.3_
  - [ ]* 14.5 Write integration tests for the full API flow
    - End-to-end: `POST /jobs` → poll `GET /jobs/{id}/status` → `GET /jobs/{id}/download`; 404/422/409 error paths; concurrent job submissions
    - Mock the LLM endpoint via `respx`
    - _Requirements: 1.1, 1.3, 1.4, 1.5, 5.2, 6.1, 6.2, 6.3_

- [x] 15. Checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [ ] 16. Implement Web UI static SPA
  - [x] 16.1 Create `static/index.html`, `static/app.js`, `static/style.css` implementing a single-page app: form to submit a `file_path` (max 1024 chars) via `POST /jobs`, job list fetched from `GET /jobs`, status polling every 3 seconds via `GET /jobs/{id}/status` until completed/failed, download button calling `GET /jobs/{id}/download`
    - Display confirmation with returned `job_id` on successful submission; display error messages on network/non-2xx failures while preserving entered form data
    - _Requirements: 12.2, 12.3, 12.4, 12.5, 12.6, 12.7, 12.8_
  - [x] 16.2 Mount `static/` directory in `app/main.py` at root path `/` using FastAPI's `StaticFiles`
    - Runnable check: `uvicorn app.main:app` then open `http://localhost:8000/` to submit a job and watch status update
    - _Requirements: 12.1_
  - [ ]* 16.3 Write integration test verifying static files are served at root and that `index.html` references the API endpoints correctly
    - _Requirements: 12.1_

- [x] 17. Checkpoint - Ensure all tests pass (end of Phase 1 POC)
  - Ensure all tests pass, ask the user if questions arise.

- [ ] 18. Document Phase 2 extension points (HLD only, no implementation)
  - [x] 18.1 Add `docs/phase2_extensions.md` describing the Streaming Persister (Requirement 8) and Webhook Notifier (Requirement 9) HLD from design.md: event subscription model (`chunk_completed`, `job_state_transition`), configuration flags (`ENABLE_STREAMING_PERSISTENCE`, `ENABLE_WEBHOOKS`), object key schema for DO Spaces, and webhook payload/HMAC schema
    - Include the Phase 2 mermaid diagrams from design.md for reference
    - _Requirements: 8.1, 8.2, 8.3, 8.4, 9.1, 9.2, 9.3, 9.4_
  - [x] 18.2 Add the event-emission hooks (no-op listener registry) to Result Aggregator and Job Manager so Phase 2 listeners can be registered without modifying core logic
    - `ResultAggregator` emits `chunk_completed(chunk_result)`; `JobManager` emits `job_state_transition(job_id, old_state, new_state)`; both accept optional listener registration functions, defaulting to an empty listener list (no behavior change when unregistered)
    - _Requirements: 8.1, 9.2_
  - [ ]* 18.3 Write unit tests verifying the listener registry hooks fire on chunk completion and state transitions without altering core behavior when no listeners are registered
    - _Requirements: 8.1, 9.2_

- [ ] 19. Implement CI/CD pipeline
  - [x] 19.1 Create `.github/workflows/ci.yml` running on push/PR: install dependencies, run `ruff` lint, run `mypy` type check, run `pytest` with coverage, fail build if coverage < 80% or any check fails
    - _Requirements: 10.1, 10.2, 10.3_
  - [x] 19.2 Extend `.github/workflows/ci.yml` (or add `deploy.yml`) with a deploy job gated on main-branch success: build Docker image from a new `Dockerfile`, push to DigitalOcean Container Registry, trigger rolling update via `doctl`, authenticating with the `DIGITALOCEAN_ACCESS_TOKEN` secret
    - _Requirements: 10.4, 10.5, 10.6_
  - [x] 19.3 Create `Dockerfile` for the FastAPI app (multi-stage build, non-root user, exposing the app port) used by the deploy step
    - _Requirements: 10.6_

- [ ] 20. Write documentation and repository setup instructions
  - [x] 20.1 Create `README.md` with quickstart commands to run against `sample_batch.json`, full API endpoint documentation (request/response schemas for `/jobs`, `/jobs/{id}/status`, `/jobs/{id}/download`), an architecture flow diagram (ingestion → scatter pool → backpressure → gather), and a discussion of scaling thresholds/memory management for up to 500,000 items
    - _Requirements: 11.1, 11.2, 11.3, 11.4_
  - [x] 20.2 Add a `docs/deployment.md` section (or extend README) with the full numbered terminal command sequence: prerequisite CLI version checks (`git --version`, `gh --version`, `doctl version`, `docker --version`) and auth (`gh auth login`, `doctl auth init`), repo init (`git init`, `git add .`, `git commit -m "initial commit"`), GitHub repo creation (`gh repo create async-batch-processor --public --source=. --push`), secret configuration (`gh secret set DIGITALOCEAN_ACCESS_TOKEN`), push (`git push -u origin main`), and verification steps (`gh run list`, `curl` health check, `doctl apps list`)
    - Include troubleshooting guidance: `gh run view --log-failed`, `gh secret list`, `doctl registry login`
    - _Requirements: 13.1, 13.2, 13.3, 13.4, 13.5, 13.6, 13.7, 13.8, 13.9_

- [x] 21. Final checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

## Notes

- Tasks marked with `*` are optional and can be skipped for faster MVP; they are not implemented by the coding agent by default.
- Phase 1 (tasks 1-17) delivers the fully working POC with LLD from design.md; Phase 2 (task 18) is HLD-only documentation plus non-invasive extension hooks, per the requirements' two-phase approach.
- Each property-based test task references its correctness property number from design.md and the requirement clause(s) it validates.
- Checkpoints (tasks 6, 9, 13, 15, 17, 21) provide natural points to pause and confirm direction before proceeding.
- Runnable-check notes on implementation tasks indicate a concrete script/command to manually verify the component in isolation; this is guidance, not a strict requirement for every task (e.g., task 1's data models are verified via import/unit test rather than a standalone script).

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1"] },
    { "id": 1, "tasks": ["2.1", "3.1", "5.1", "7.1"] },
    { "id": 2, "tasks": ["2.2", "3.2", "7.2", "5.2", "5.3"] },
    { "id": 3, "tasks": ["3.3", "3.4", "4.1", "7.3"] },
    { "id": 4, "tasks": ["4.2", "7.4", "8.1"] },
    { "id": 5, "tasks": ["8.2", "8.3"] },
    { "id": 6, "tasks": ["8.4", "8.5", "10.1"] },
    { "id": 7, "tasks": ["10.2", "10.3", "10.4", "11.1"] },
    { "id": 8, "tasks": ["11.2", "12.1"] },
    { "id": 9, "tasks": ["11.3", "12.2", "14.1"] },
    { "id": 10, "tasks": ["14.2", "14.3", "14.4"] },
    { "id": 11, "tasks": ["14.5", "16.1"] },
    { "id": 12, "tasks": ["16.2"] },
    { "id": 13, "tasks": ["16.3", "18.1"] },
    { "id": 14, "tasks": ["18.2"] },
    { "id": 15, "tasks": ["18.3", "19.1", "19.3"] },
    { "id": 16, "tasks": ["19.2", "20.1"] },
    { "id": 17, "tasks": ["20.2"] }
  ]
}
```
