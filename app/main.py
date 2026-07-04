"""FastAPI application entrypoint for the Async Batch Processor.

This module will be populated with additional route handlers in later
tasks (see task 2 and task 14 in tasks.md).
"""

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from app.routers import health, jobs

app = FastAPI(title="Async Batch Processor")

app.include_router(health.router)
app.include_router(jobs.router)

# IMPORTANT: the static files mount must be added AFTER the API routers are
# included. StaticFiles mounted at "/" matches broadly, so mounting it first
# would shadow all API routes below it.
app.mount("/", StaticFiles(directory="static", html=True), name="static")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, reload=True)
