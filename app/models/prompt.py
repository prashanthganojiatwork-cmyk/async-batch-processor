"""PromptItem model for the Async Batch Processor."""

from __future__ import annotations

from typing import Any, Dict

from pydantic import BaseModel, Field

from app.config import DEFAULT_MODEL


class PromptItem(BaseModel):
    """A single record within the input batch file."""

    index: int
    prompt: str
    model: str = DEFAULT_MODEL
    parameters: Dict[str, Any] = Field(default_factory=dict)
