"""Job Manager: orchestrates the full batch processing pipeline.

Implements the Job Manager interface from design.md's LLD:

    create_job(file_path, callback_url?) -> Job_ID
      - Validates file existence and basic structure (first bytes)
      - Stores job record in State Store
      - Spawns background task via asyncio.create_task

    run_job(job_id)
      - Transitions state: queued -> processing
      - Delegates to ChunkDispatcher -> WorkerPool -> Result Aggregator
      - On completion: transitions state -> completed (or failed)

Wires together every component built so far: `parser.stream_prompt_items`,
`dispatcher.chunk_stream`, `worker_pool.WorkerPool`,
`backpressure.BackpressureController`, `aggregator.ResultAggregator`, and
`state_store.StateStore`.

Item-level validation isolation (task 11.2): `stream_prompt_items` yields an
`InvalidPromptItem` sentinel (rather than raising) for a raw record that
fails to construct into a `PromptItem` (e.g. missing "prompt" field).
`run_job` recognizes this sentinel *before* handing a chunk to the Worker
Pool, records a `FailureRecord(error_type=ErrorType.VALIDATION_ERROR)`
directly via the aggregator, and excludes it from the chunk actually sent
to `pool.process_chunk` — so the inference endpoint is never invoked for a
malformed item, while every other (valid) item in the same chunk still
gets processed normally.
"""

from __future__ import annotations

import asyncio
import sys
from typing import Callable, List, Optional, Set
from uuid import UUID, uuid4

import httpx

from app.config import CHUNK_SIZE, INFERENCE_API_KEY, MAX_CONCURRENCY, FLUSH_INTERVAL
from app.models import ChunkResult, JobStatus, FailureRecord
from app.models.enums import ErrorType
from app.models.prompt import PromptItem
from app.services.aggregator import ResultAggregator
from app.services.backpressure import BackpressureController
from app.services.dispatcher import memory_aware_chunk_stream
from app.services.parser import InvalidPromptItem, stream_prompt_items
from app.services.state_store import StateStore
from app.services.worker_pool import WorkerPool


class JobManager:
    """Orchestrates job creation and background pipeline execution.

    A fresh `WorkerPool` and `BackpressureController` are constructed per
    job (in `run_job`), which is the simplest approach for the POC and
    avoids cross-job state bleed (e.g. one job's adaptive concurrency
    reduction leaking into another job's pool).
    """

    def __init__(
        self,
        state_store: StateStore,
        endpoint_url: str,
        api_key: Optional[str] = INFERENCE_API_KEY,
        max_concurrency: int = MAX_CONCURRENCY,
        chunk_size: int = CHUNK_SIZE,
        flush_interval: int = FLUSH_INTERVAL,
        on_chunk_completed: Optional[Callable[[ChunkResult], None]] = None,
        on_job_state_transition: Optional[
            Callable[[UUID, JobStatus, JobStatus], None]
        ] = None,
    ) -> None:
        self._state_store = state_store
        self._endpoint_url = endpoint_url
        self._api_key = api_key
        self._max_concurrency = max_concurrency
        self._chunk_size = chunk_size
        self._aggregator = ResultAggregator(state_store, flush_interval=flush_interval)
        # Phase 2 extension hooks (see docs/phase2_extensions.md). Both
        # default to None, in which case they are never invoked and Phase 1
        # behavior is unchanged. `on_chunk_completed` lives here (rather than
        # in ResultAggregator) because JobManager is the component that
        # actually holds ChunkResult objects; ResultAggregator.collect()
        # only ever sees individual InferenceResult/FailureRecord entries.
        self._on_chunk_completed = on_chunk_completed
        self._on_job_state_transition = on_job_state_transition
        # Keep strong references to background tasks so they aren't
        # garbage-collected mid-flight (asyncio best practice for
        # fire-and-forget tasks).
        self._background_tasks: Set["asyncio.Task[None]"] = set()

    def _transition_state(self, job_id: UUID, new_state: JobStatus) -> None:
        """Transition job state in the StateStore and fire the optional
        `job_state_transition` listener (Phase 2 extension hook).
        """
        job = self._state_store.get_job(job_id)
        old_state = job.status if job is not None else JobStatus.QUEUED
        self._state_store.transition_state(job_id, new_state)
        if self._on_job_state_transition is not None:
            self._on_job_state_transition(job_id, old_state, new_state)

    async def create_job(self, file_path: str, callback_url: Optional[str] = None) -> UUID:
        """Validate the batch file, store a job record, and start processing.

        Does one synchronous pass over the file via `stream_prompt_items` to
        both count `total_items` and eagerly surface `FileNotFoundError` /
        `MalformedJSONError` / `EmptyBatchError` to the caller (per
        design.md's Job Manager LLD: "Validates file existence and basic
        structure" so 404/422 cases surface synchronously, not silently
        inside the background task).

        Note: for a 500K-item file this means reading the file twice (once
        here to count, once in `run_job` to actually process). This is an
        acceptable POC tradeoff — a production version could avoid the
        double pass by not requiring `total_items` upfront, or by doing a
        cheaper structural check instead of a full count.
        """
        total_items = sum(1 for _ in stream_prompt_items(file_path))

        job_id = uuid4()
        self._state_store.create_job(job_id, total_items, file_path, callback_url)

        task = asyncio.create_task(self.run_job(job_id, file_path))
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

        return job_id

    async def run_job(self, job_id: UUID, file_path: str) -> None:
        """Run the full Chunk Dispatcher -> Worker Pool -> Aggregator pipeline.

        Creates a fresh WorkerPool + BackpressureController for this job,
        streams items via `stream_prompt_items` + `chunk_stream` (bounding
        in-flight chunks to the current chunk being processed, per
        design.md Algorithm C's "current + 1 prefetch" — `chunk_stream` is
        a lazy generator, so only one materialized chunk is ever held at a
        time here, satisfying that bound), and finalizes the job when done.
        """
        self._transition_state(job_id, JobStatus.PROCESSING)

        pool = WorkerPool(max_concurrency=self._max_concurrency)
        controller = BackpressureController(
            endpoint_url=self._endpoint_url,
            signal_throttle=pool.signal_throttle,
            signal_recovery=pool.signal_recovery,
            api_key=self._api_key,
        )

        async with httpx.AsyncClient() as http_client:
            try:
                items = stream_prompt_items(file_path)
                chunk_index = 0
                async for raw_chunk in memory_aware_chunk_stream(items, self._chunk_size):
                    valid_chunk: List[PromptItem] = []
                    for entry in raw_chunk:
                        if isinstance(entry, InvalidPromptItem):
                            # Task 11.2: malformed item, isolated without
                            # invoking the inference endpoint.
                            self._aggregator.collect(
                                job_id,
                                FailureRecord(
                                    item_index=entry.index,
                                    error_type=ErrorType.VALIDATION_ERROR,
                                    http_status=None,
                                    message=entry.message,
                                    attempts=0,
                                ),
                            )
                        else:
                            valid_chunk.append(entry)

                    if valid_chunk:
                        chunk_result = await pool.process_chunk(
                            valid_chunk, controller, http_client, chunk_index=chunk_index
                        )
                        if self._on_chunk_completed is not None:
                            self._on_chunk_completed(chunk_result)
                        for success in chunk_result.successes:
                            self._aggregator.collect(job_id, success)
                        for failure in chunk_result.failures:
                            self._aggregator.collect(job_id, failure)

                    chunk_index += 1
            finally:
                # `finalize` transitions the job to COMPLETED/FAILED
                # internally (via the aggregator). Fire the
                # `job_state_transition` listener here, after the fact,
                # since the aggregator owns that decision and doesn't know
                # about JobManager's listener.
                self._aggregator.finalize(job_id)
                final_job = self._state_store.get_job(job_id)
                if self._on_job_state_transition is not None and final_job is not None:
                    self._on_job_state_transition(
                        job_id, JobStatus.PROCESSING, final_job.status
                    )


if __name__ == "__main__":

    async def _main() -> None:
        import respx
        from httpx import Response

        if len(sys.argv) != 2:
            print("Usage: python -m app.services.job_manager <file_path>")
            sys.exit(1)

        file_path = sys.argv[1]
        endpoint_url = "https://mock-inference.local/v1/infer"

        with respx.mock(assert_all_called=False) as mock_router:
            mock_router.post(endpoint_url).mock(
                return_value=Response(
                    200,
                    json={
                        "choices": [{"message": {"content": "mocked reply"}}],
                        "usage": {"completion_tokens": 2},
                    },
                )
            )

            store = StateStore()
            manager = JobManager(store, endpoint_url=endpoint_url)

            job_id = await manager.create_job(file_path)
            print(f"Created job {job_id}, running in background...")

            # Demo needs to wait for the background task to reach a
            # terminal state; poll status rather than reaching into
            # internals, matching how an external caller would observe
            # progress.
            while True:
                job = store.get_job(job_id)
                assert job is not None
                if job.status in (JobStatus.COMPLETED, JobStatus.FAILED):
                    break
                await asyncio.sleep(0.05)

            report = store.get_results(job_id)
            print(
                "Final report summary: "
                f"status={job.status.value} "
                f"total={report.metadata['total']} "
                f"completed={report.metadata['completed']} "
                f"failed={report.metadata['failed']} "
                f"results={len(report.results)} "
                f"errors={len(report.errors)}"
            )

    asyncio.run(_main())
