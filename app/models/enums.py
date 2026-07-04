"""Enumerations for the Async Batch Processor data models."""

from __future__ import annotations

from enum import Enum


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
