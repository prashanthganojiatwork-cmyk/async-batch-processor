"""JobRecord model for the Async Batch Processor."""

from __future__ import annotations

from datetime import datetime
from typing import Optional
from uuid import UUID

from pydantic import BaseModel, Field

from app.models.enums import JobStatus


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
