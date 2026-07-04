"""Configuration constants for the Async Batch Processor.

These values back the algorithms described in design.md (Chunk Dispatcher,
Worker Pool adaptive concurrency, Backpressure Controller, Result Aggregator,
and memory ceiling enforcement).
"""

import os

# Chunk Dispatcher: number of PromptItems per chunk (design.md Algorithm C)
CHUNK_SIZE: int = 500

# Worker Pool: maximum number of simultaneously active inference calls
MAX_CONCURRENCY: int = 50

# Backpressure Controller: exponential backoff parameters (design.md Algorithm B)
BASE_DELAY: float = 1.0
MAX_DELAY: float = 60.0
MAX_RETRIES: int = 5
JITTER_FACTOR: float = 0.25

# Worker Pool adaptive concurrency (design.md Algorithm A)
# Floor below which effective concurrency will never be reduced.
MIN_CONCURRENCY: int = 2
# Number of throttle (429) signals within THROTTLE_WINDOW_SECONDS required
# to trigger a concurrency halving.
THROTTLE_THRESHOLD: int = 3
# Sliding window (seconds) over which throttle signals are counted toward
# THROTTLE_THRESHOLD.
THROTTLE_WINDOW_SECONDS: float = 5.0
# Duration (seconds) with no throttle signals required before concurrency
# is allowed to ramp back up.
RECOVERY_WINDOW_SECONDS: float = 60.0
# Number of concurrency slots added per recovery step (linear ramp).
RECOVERY_STEP: int = 2

# Result Aggregator: number of results buffered before flushing to State Store
FLUSH_INTERVAL: int = 100

# Memory ceiling (bytes) for pausing Chunk dispatch (design.md Algorithm C).
# Default: 512 MB.
MEMORY_CEILING: int = 512 * 1024 * 1024

# Default Inference_Endpoint target model (Requirement 2.5)
DEFAULT_MODEL: str = "meta-llama-3-8b-instruct"

# Inference endpoint URL used by JobManager/BackpressureController to reach
# the LLM inference API. This is a placeholder for the POC — override via
# the INFERENCE_ENDPOINT_URL environment variable for real usage (e.g.
# pointing at Together AI, an internal gateway, etc.).
INFERENCE_ENDPOINT_URL: str = os.environ.get(
    "INFERENCE_ENDPOINT_URL", "https://api.together.xyz/v1/chat/completions"
)

# API key for the inference endpoint, sent as `Authorization: Bearer <key>`
# by BackpressureController.execute. Defaults to an empty string, meaning
# "no auth configured" — this works fine against unauthenticated
# mocks/local endpoints, but should be set via the INFERENCE_API_KEY
# environment variable for real providers (Together AI, OpenAI,
# DigitalOcean's Gradient AI Platform serverless inference, etc.).
INFERENCE_API_KEY: str = os.environ.get("INFERENCE_API_KEY", "")
