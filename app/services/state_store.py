"""In-memory State Store for the Async Batch Processor.

Implements the State Store interface from design.md's LLD:
    create_job(job_id, total_items, file_path) -> JobRecord
    get_job(job_id) -> JobRecord | None
    update_progress(job_id, completed_delta, failed_delta)
    flush_results(job_id, results_batch)
    get_results(job_id) -> StructuredReport
    transition_state(job_id, new_state)

This is a Phase 1, single-process, in-memory implementation (dict-based).
It is intentionally written behind a well-defined class boundary so it can
be swapped for a hybrid (memory + DO Spaces) implementation in Phase 2
without any caller changes (per design.md "Storage abstraction").
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional
from uuid import UUID

from app.models import (
    FailureRecord,
    InferenceResult,
    JobRecord,
    JobStatus,
    StructuredReport,
)


@dataclass
class _JobResults:
    """Internal container for a job's accumulated results/errors.

    Not exposed to callers directly — StateStore only returns
    StructuredReport / JobRecord, never this internal structure.
    """

    results: List[InferenceResult] = field(default_factory=list)
    errors: List[FailureRecord] = field(default_factory=list)


class StateStore:
    """In-memory, dict-based implementation of the State Store interface.

    Thread-safety is not required: this is a single-process asyncio
    application and all mutation happens on the event loop.
    """

    def __init__(self) -> None:
        self._jobs: Dict[UUID, JobRecord] = {}
        self._results: Dict[UUID, _JobResults] = {}

    def create_job(
        self,
        job_id: UUID,
        total_items: int,
        file_path: str,
        callback_url: Optional[str] = None,
    ) -> JobRecord:
        """Create and store a new JobRecord in the `queued` state."""
        job = JobRecord(
            job_id=job_id,
            file_path=file_path,
            status=JobStatus.QUEUED,
            total_items=total_items,
            callback_url=callback_url,
        )
        self._jobs[job_id] = job
        self._results[job_id] = _JobResults()
        return job

    def get_job(self, job_id: UUID) -> Optional[JobRecord]:
        """Return the JobRecord for job_id, or None if it doesn't exist."""
        return self._jobs.get(job_id)

    def list_jobs(self) -> List[JobRecord]:
        """Return all known JobRecords (for GET /jobs listing)."""
        return list(self._jobs.values())

    def update_progress(
        self, job_id: UUID, completed_delta: int = 0, failed_delta: int = 0
    ) -> JobRecord:
        """Increment completed/failed counters for a job.

        `pending_items` is a computed property on JobRecord
        (total - completed - failed), so it always stays consistent.
        """
        job = self._require_job(job_id)
        job.completed_items += completed_delta
        job.failed_items += failed_delta
        return job

    def flush_results(
        self,
        job_id: UUID,
        results_batch: List[InferenceResult],
        errors_batch: Optional[List[FailureRecord]] = None,
    ) -> None:
        """Persist a batch of results/errors for a job.

        `results_batch` holds successful InferenceResults. `errors_batch`
        (optional) holds FailureRecords collected in the same flush.
        """
        bucket = self._require_results(job_id)
        bucket.results.extend(results_batch)
        if errors_batch:
            bucket.errors.extend(errors_batch)

    def get_results(self, job_id: UUID) -> StructuredReport:
        """Return the StructuredReport (results + errors + metadata) for a job."""
        job = self._require_job(job_id)
        bucket = self._require_results(job_id)

        duration_s: Optional[float] = None
        if job.completed_at is not None:
            duration_s = (job.completed_at - job.created_at).total_seconds()

        metadata = {
            "total": job.total_items,
            "completed": job.completed_items,
            "failed": job.failed_items,
            "duration_s": duration_s,
        }
        return StructuredReport(
            job_id=job_id,
            metadata=metadata,
            results=list(bucket.results),
            errors=list(bucket.errors),
        )

    def transition_state(self, job_id: UUID, new_state: JobStatus) -> JobRecord:
        """Transition a job's status.

        Records `completed_at` when transitioning to `completed`.
        """
        job = self._require_job(job_id)
        job.status = new_state
        if new_state == JobStatus.COMPLETED:
            job.completed_at = datetime.utcnow()
        return job

    def _require_job(self, job_id: UUID) -> JobRecord:
        job = self._jobs.get(job_id)
        if job is None:
            raise KeyError(f"Job not found: {job_id}")
        return job

    def _require_results(self, job_id: UUID) -> _JobResults:
        bucket = self._results.get(job_id)
        if bucket is None:
            raise KeyError(f"Job not found: {job_id}")
        return bucket
