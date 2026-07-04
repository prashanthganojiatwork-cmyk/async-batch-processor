"""Configuration constants for the Async Batch Processor.

These values back the algorithms described in design.md (Chunk Dispatcher,
Worker Pool adaptive concurrency, Backpressure Controller, Result Aggregator,
and memory ceiling enforcement).
"""

# Chunk Dispatcher: number of PromptItems per chunk (design.md Algorithm C)
CHUNK_SIZE: int = 500

# Worker Pool: maximum number of simultaneously active inference calls
MAX_CONCURRENCY: int = 50

# Backpressure Controller: exponential backoff parameters (design.md Algorithm B)
BASE_DELAY: float = 1.0
MAX_DELAY: float = 60.0
MAX_RETRIES: int = 5
JITTER_FACTOR: float = 0.25

# Result Aggregator: number of results buffered before flushing to State Store
FLUSH_INTERVAL: int = 100

# Memory ceiling (bytes) for pausing Chunk dispatch (design.md Algorithm C).
# Default: 512 MB.
MEMORY_CEILING: int = 512 * 1024 * 1024

# Default Inference_Endpoint target model (Requirement 2.5)
DEFAULT_MODEL: str = "meta-llama-3-8b-instruct"
