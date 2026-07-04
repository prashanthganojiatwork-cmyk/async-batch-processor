"""Result Aggregator for the Async Batch Processor.

Implements the Result Aggregator interface from design.md's LLD:
    init(flush_interval=100)
    collect(job_id, item_index, result: Success | Failure)
        - Buffers result in memory
        - On buffer reaching flush_interval: flush to State Store
    finalize(job_id) -> StructuredReport
        - Flushes remaining buffer
        - Compiles final report { results, errors, metadata }

Buffering is per-job so multiple jobs can be aggregated concurrently without
interference. Progress counters (`StateStore.update_progress`) are updated on
every `collect()` call (independent of flushing) so status polling reflects
live progress even before a flush occurs.

Phase 2 note (see docs/phase2_extensions.md): design.md's HLD conceptually
attaches the `chunk_completed` event to the Result Aggregator. In this Phase
1 implementation, `ResultAggregator.collect()` only ever sees individual
`InferenceResult` / `FailureRecord` entries — it never receives a whole
`ChunkResult` — so the concrete `on_chunk_completed` listener hook is
implemented on `JobManager` instead, which does hold `ChunkResult` objects.
This keeps the hook's payload (a full `ChunkResult`) faithful to the HLD
while placing it where it can actually be fired without changing this
class's collect()/finalize() contract.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Union
from uuid import UUID

from app.config import FLUSH_INTERVAL
from app.models import (
    FailureRecord,
    InferenceResult,
    JobStatus,
    StructuredReport,
)
from app.services.state_store import StateStore


@dataclass
class _Buffer:
    """Per-job in-memory buffer awaiting flush to the State Store."""

    results: List[InferenceResult] = field(default_factory=list)
    errors: List[FailureRecord] = field(default_factory=list)

    def count(self) -> int:
        return len(self.results) + len(self.errors)


class ResultAggregator:
    """Buffers per-item results/errors and periodically flushes to StateStore.

    Per design.md Property 9 (Result Flush Interval): no more than
    `flush_interval` items accumulate in the buffer between flushes. A flush
    happens exactly when the combined buffered count reaches
    `flush_interval` — not before, not after.
    """

    def __init__(self, state_store: StateStore, flush_interval: int = FLUSH_INTERVAL) -> None:
        self._state_store = state_store
        self._flush_interval = flush_interval
        self._buffers: Dict[UUID, _Buffer] = {}
        # Demo/debug counter only — not part of the production API contract.
        self._flush_count = 0

    def collect(self, job_id: UUID, result: Union[InferenceResult, FailureRecord]) -> None:
        """Buffer a single item's result and update live progress counters.

        Flushes the buffer to the State Store as soon as the combined
        results+errors count for this job reaches `flush_interval`.
        """
        buffer = self._buffers.setdefault(job_id, _Buffer())

        if isinstance(result, InferenceResult):
            buffer.results.append(result)
            self._state_store.update_progress(job_id, completed_delta=1, failed_delta=0)
        else:
            buffer.errors.append(result)
            self._state_store.update_progress(job_id, completed_delta=0, failed_delta=1)

        if buffer.count() >= self._flush_interval:
            self._flush(job_id, buffer)

    def finalize(self, job_id: UUID) -> StructuredReport:
        """Flush any remaining buffered items and compile the final report.

        Transitions the job to `FAILED` if every processed item failed,
        otherwise `COMPLETED` (per design.md's Graceful Degradation note).
        """
        buffer = self._buffers.get(job_id)
        if buffer is not None and buffer.count() > 0:
            self._flush(job_id, buffer)

        job = self._state_store.get_job(job_id)
        if job is not None and job.total_items > 0 and job.failed_items == job.total_items:
            self._state_store.transition_state(job_id, JobStatus.FAILED)
        else:
            self._state_store.transition_state(job_id, JobStatus.COMPLETED)

        return self._state_store.get_results(job_id)

    def _flush(self, job_id: UUID, buffer: _Buffer) -> None:
        self._state_store.flush_results(job_id, list(buffer.results), list(buffer.errors))
        buffer.results.clear()
        buffer.errors.clear()
        self._flush_count += 1


def _demo() -> None:
    """Simulate collecting 250 mock results with flush_interval=100.

    Prints the number of flush operations performed, matching design.md's
    runnable-check expectation: floor(N/F) flushes during collect() plus one
    final flush in finalize() for the remainder.
    """
    from uuid import uuid4

    store = StateStore()
    job_id = uuid4()
    store.create_job(job_id, total_items=250, file_path="mock.json")
    store.transition_state(job_id, JobStatus.PROCESSING)

    aggregator = ResultAggregator(store, flush_interval=100)

    for i in range(250):
        if i % 25 == 0 and i != 0:
            # Sprinkle in a few failures to keep the demo realistic.
            result: Union[InferenceResult, FailureRecord] = FailureRecord(
                item_index=i,
                error_type="server_error",  # type: ignore[arg-type]
                http_status=500,
                message="mock failure",
                attempts=1,
            )
        else:
            result = InferenceResult(
                item_index=i,
                response=f"mock response {i}",
                model="meta-llama-3-8b-instruct",
                latency_ms=12.5,
                token_count=42,
            )
        aggregator.collect(job_id, result)

    report = aggregator.finalize(job_id)

    print(f"Flushes performed: {aggregator._flush_count}")
    print(
        "Final report summary: "
        f"total={report.metadata['total']} "
        f"completed={report.metadata['completed']} "
        f"failed={report.metadata['failed']} "
        f"results={len(report.results)} "
        f"errors={len(report.errors)}"
    )


if __name__ == "__main__":
    _demo()
