"""Core data models for the Async Batch Processor.

These models mirror the Data Models section of design.md:
JobRecord, PromptItem, InferenceResult, FailureRecord, ChunkResult,
StructuredReport, and BackpressureState.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional
from uuid import UUID

from pydantic import BaseModel, Field

from app.config import DEFAULT_MODEL


class JobStatus(str, Enum):
    """Lifecycle states for a Job (design.md JobRecord.status)."""

    QUEUED = "queued"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"


class ErrorType(str, Enum):
    """Classification of failure causes (design.md FailureRecord.error_type)."""

    RATE_LIMIT_EXHAUSTED = "rate_limit_exhausted"
    SERVER_ERROR = "server_error"
    VALIDATION_ERROR = "validation_error"
    TIMEOUT = "timeout"
    INTERNAL_ERROR = "internal_error"


class JobRecord(BaseModel):
    """Tracks the lifecycle and progress of a single batch Job."""

    job_id: UUID
    file_path: str
    status: JobStatus = JobStatus.QUEUED
    total_items: int
    completed_items: int = 0
    failed_items: int = 0
    created_at: datetime = Field(default_factory=datetime.utcnow)
    completed_at: Optional[datetime] = None
    callback_url: Optional[str] = None

    @property
    def pending_items(self) -> int:
        """Computed as total - completed - failed (design.md JobRecord)."""
        return self.total_items - self.completed_items - self.failed_items


class PromptItem(BaseModel):
    """A single record within the input batch file."""

    index: int
    prompt: str
    model: str = DEFAULT_MODEL
    parameters: Dict[str, Any] = Field(default_factory=dict)


class InferenceResult(BaseModel):
    """A successful inference response for a single PromptItem."""

    item_index: int
    response: str
    model: str
    latency_ms: float
    token_count: int


class FailureRecord(BaseModel):
    """Records the details of a failed PromptItem."""

    item_index: int
    error_type: ErrorType
    http_status: Optional[int] = None
    message: str
    attempts: int


class ChunkResult(BaseModel):
    """The outcome of processing a single Chunk of PromptItems."""

    chunk_index: int
    successes: List[InferenceResult] = Field(default_factory=list)
    failures: List[FailureRecord] = Field(default_factory=list)


class StructuredReport(BaseModel):
    """The final aggregated report for a completed Job."""

    job_id: UUID
    metadata: Dict[str, Any]
    results: List[InferenceResult] = Field(default_factory=list)
    errors: List[FailureRecord] = Field(default_factory=list)


class BackpressureState(BaseModel):
    """Tracks the adaptive concurrency/backpressure state of the Worker Pool."""

    current_concurrency: int
    max_concurrency: int
    consecutive_429_count: int = 0
    last_throttle_time: Optional[datetime] = None
    recovery_rate: float = 1.0
