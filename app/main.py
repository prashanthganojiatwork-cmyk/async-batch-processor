"""FastAPI application entrypoint for the Async Batch Processor.

This module will be populated with the FastAPI app instance and route
handlers in later tasks (see task 2 and task 14 in tasks.md).
"""

from fastapi import FastAPI

app = FastAPI(title="Async Batch Processor")


@app.get("/health")
async def health() -> dict[str, str]:
    """Simple liveness check endpoint."""
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, reload=True)
