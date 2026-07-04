# syntax=docker/dockerfile:1
#
# Multi-stage Dockerfile for the Async Batch Processor FastAPI app.
#
# Stage 1 ("builder"): installs the project and its runtime dependencies into
#   an isolated location using pip, based on pyproject.toml.
# Stage 2 (final runtime): a slim image containing only the installed
#   packages, application code, and static assets, run as a non-root user.

# ---------------------------------------------------------------------------
# Builder stage
# ---------------------------------------------------------------------------
FROM python:3.9-slim AS builder

WORKDIR /build

# Install build tooling needed for packages with native extensions (if any)
# and keep the layer cache-friendly by copying dependency metadata first.
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml ./
COPY app ./app

# Install the project (runtime dependencies only, no dev/test extras) into a
# dedicated prefix so it can be copied wholesale into the final stage.
RUN pip install --no-cache-dir --prefix=/install .

# ---------------------------------------------------------------------------
# Final runtime stage
# ---------------------------------------------------------------------------
FROM python:3.9-slim AS runtime

# Create a non-root user/group to run the application.
RUN groupadd --gid 1000 appuser \
    && useradd --uid 1000 --gid appuser --shell /usr/sbin/nologin --create-home appuser

WORKDIR /app

# Copy installed Python packages (and console scripts) from the builder stage.
COPY --from=builder /install /usr/local

# Copy application code and static assets needed at runtime.
COPY app ./app
COPY static ./static
COPY sample_batch.json ./sample_batch.json

# Ensure the non-root user owns the application directory.
RUN chown -R appuser:appuser /app

USER appuser

# Matches uvicorn.run(..., port=8000) in app/main.py.
EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
