"""Result-related models for the Async Batch Processor.

InferenceResult, FailureRecord, ChunkResult, StructuredReport, and
BackpressureState.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional
from uuid import UUID

from pydantic import BaseModel, Field

from app.models.enums import ErrorType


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
