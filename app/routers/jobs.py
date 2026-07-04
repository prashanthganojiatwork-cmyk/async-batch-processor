"""Jobs router: REST API wiring for the Job Manager.

Exposes the FastAPI Server interface from design.md's LLD:

    POST /jobs
    GET /jobs/{id}/status
    GET /jobs/{id}/download
    GET /jobs

Follows the same APIRouter pattern as app/routers/health.py. A
module-level singleton StateStore + JobManager is used for the POC (per
design.md's "In-memory dict" decision for Phase 1) — a real app might wire
these via FastAPI dependency injection / app.state instead.
"""

from __future__ import annotations

from datetime import datetime
from typing import List, Optional
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from app.config import INFERENCE_API_KEY, INFERENCE_ENDPOINT_URL
from app.models import JobRecord, JobStatus, StructuredReport
from app.services.job_manager import JobManager
from app.services.parser import EmptyBatchError, MalformedJSONError
from app.services.state_store import StateStore

router = APIRouter(prefix="/jobs")

# Module-level singletons (POC — see module docstring).
state_store = StateStore()
job_manager = JobManager(
    state_store, endpoint_url=INFERENCE_ENDPOINT_URL, api_key=INFERENCE_API_KEY
)


class JobSubmitRequest(BaseModel):
    """Request body for POST /jobs."""

    file_path: str
    callback_url: Optional[str] = None


class JobSubmitResponse(BaseModel):
    """Response body for POST /jobs."""

    job_id: str
    status: str


class JobStatusResponse(BaseModel):
    """Response body for GET /jobs/{id}/status and GET /jobs (list items)."""

    job_id: str
    status: JobStatus
    total: int
    completed: int
    failed: int
    pending: int
    created_at: datetime
    completed_at: Optional[datetime] = None


@router.post("", status_code=202, response_model=JobSubmitResponse)
async def submit_job(request: JobSubmitRequest) -> JobSubmitResponse:
    """Submit a new batch job for processing.

    Delegates to JobManager.create_job, which eagerly validates the file
    and raises FileNotFoundError / MalformedJSONError / EmptyBatchError
    synchronously (per design.md's Error Handling table).
    """
    try:
        job_id = await job_manager.create_job(request.file_path, request.callback_url)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except MalformedJSONError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except EmptyBatchError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    return JobSubmitResponse(job_id=str(job_id), status="queued")


@router.get("/{job_id}/status", response_model=JobStatusResponse)
async def get_job_status(job_id: str) -> JobStatusResponse:
    """Return progress/status for a job. 404 if the job ID is unknown."""
    parsed_id = _parse_job_id(job_id)

    job = state_store.get_job(parsed_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Job not found: {job_id}")

    return _to_status_response(job)


@router.get("/{job_id}/download", response_model=StructuredReport)
async def download_job(job_id: str) -> StructuredReport:
    """Return the full StructuredReport for a completed/failed job.

    404 if the job ID is unknown; 409 if the job is still queued/processing.
    """
    parsed_id = _parse_job_id(job_id)

    job = state_store.get_job(parsed_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Job not found: {job_id}")

    if job.status in (JobStatus.QUEUED, JobStatus.PROCESSING):
        raise HTTPException(
            status_code=409, detail=f"Job {job_id} is still {job.status.value}"
        )

    return state_store.get_results(parsed_id)


@router.get("", response_model=List[JobStatusResponse])
async def list_jobs() -> List[JobStatusResponse]:
    """List all jobs with status and progress counters (for the Web UI)."""
    return [_to_status_response(job) for job in state_store.list_jobs()]


def _parse_job_id(job_id: str) -> UUID:
    """Parse a job_id path param as a UUID, raising 404 on invalid format.

    404 (rather than a separate 400) keeps behavior simple and consistent
    with "unknown job ID" — an invalid UUID can never correspond to a real
    job either way.
    """
    try:
        return UUID(job_id)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=f"Job not found: {job_id}") from exc


def _to_status_response(job: JobRecord) -> JobStatusResponse:
    return JobStatusResponse(
        job_id=str(job.job_id),
        status=job.status,
        total=job.total_items,
        completed=job.completed_items,
        failed=job.failed_items,
        pending=job.pending_items,
        created_at=job.created_at,
        completed_at=job.completed_at,
    )
