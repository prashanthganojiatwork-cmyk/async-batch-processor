"""Core data models for the Async Batch Processor.

These models mirror the Data Models section of design.md:
JobRecord, PromptItem, InferenceResult, FailureRecord, ChunkResult,
StructuredReport, and BackpressureState.

This package re-exports everything so existing imports like
`from app.models import JobRecord` continue to work unchanged.
"""

from app.models.enums import ErrorType, JobStatus
from app.models.job import JobRecord
from app.models.prompt import PromptItem
from app.models.results import (
    BackpressureState,
    ChunkResult,
    FailureRecord,
    InferenceResult,
    StructuredReport,
)

__all__ = [
    "JobStatus",
    "ErrorType",
    "JobRecord",
    "PromptItem",
    "InferenceResult",
    "FailureRecord",
    "ChunkResult",
    "StructuredReport",
    "BackpressureState",
]
