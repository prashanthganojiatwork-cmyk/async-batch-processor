"""Health check router.

Exposes GET /health as a FastAPI APIRouter, included by app/main.py.
"""

from fastapi import APIRouter

router = APIRouter()


@router.get("/health")
async def health() -> dict[str, str]:
    """Simple liveness check endpoint."""
    return {"status": "ok"}
