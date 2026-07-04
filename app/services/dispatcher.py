"""Chunk Dispatcher: partitions a stream of PromptItems into fixed-size chunks.

Implements the pure chunking portion of design.md's Chunk Dispatcher /
Algorithm C ("Streaming / Memory Management — 500K Item Strategy"). This
module intentionally does NOT implement the memory-ceiling-aware dispatch
loop (prefetch queue, pause/resume on memory pressure) — that is added later
by extending this module (see design.md Algorithm C and task 12.1).

`chunk_stream` is a pure partitioning function with no I/O of its own: it
accepts any `Iterator[PromptItem]` (composing naturally with
`app.services.parser.stream_prompt_items`) and yields lists of at most
`chunk_size` items, preserving order and never dropping or duplicating
items. This is the behavior captured by design.md's Property 1 (Chunking
Preserves All Items): concatenating all yielded chunks reproduces the
original sequence, every chunk but possibly the last has exactly
`chunk_size` items, and no item is omitted or duplicated.
"""

from __future__ import annotations

import asyncio
import resource
import sys
from typing import AsyncIterator, Iterator, List, TypeVar

from app.config import CHUNK_SIZE, MEMORY_CEILING
from app.models import PromptItem
from app.services.parser import stream_prompt_items

T = TypeVar("T")


def chunk_stream(items: Iterator[T], chunk_size: int) -> Iterator[List[T]]:
    """Partition a stream of PromptItems into chunks of at most `chunk_size`.

    Pure partitioning: consumes `items` lazily and yields lists of exactly
    `chunk_size` items, except possibly the final chunk which may be
    smaller. Does not perform any I/O, memory management, or dispatch
    control — see design.md Algorithm C for the fuller dispatch loop that
    wraps this function (added in a later task).

    Args:
        items: Any iterator of PromptItem, e.g. `stream_prompt_items(path)`.
        chunk_size: Maximum number of items per chunk. Must be >= 1.

    Yields:
        Lists of PromptItem, each of length `chunk_size` except possibly
        the last, which may be shorter. If `items` is empty, no chunks are
        yielded.

    Raises:
        ValueError: If `chunk_size` is less than 1.
    """
    if chunk_size < 1:
        raise ValueError(f"chunk_size must be >= 1, got {chunk_size}")

    chunk: List[T] = []
    for item in items:
        chunk.append(item)
        if len(chunk) == chunk_size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


def get_process_memory_bytes() -> int:
    """Return the current process's peak resident set size, in bytes.

    Uses `resource.getrusage(resource.RUSAGE_SELF).ru_maxrss`, which is
    reported in kilobytes on Linux but bytes on macOS (BSD-derived
    platforms) — a well-known stdlib inconsistency. This normalizes both
    to bytes so callers (the memory ceiling check in design.md Algorithm C)
    can compare directly against `MEMORY_CEILING` regardless of platform.

    Chosen over `psutil` to avoid adding a new dependency (`psutil` is not
    listed in pyproject.toml) — `resource` is stdlib and sufficient for the
    POC's coarse-grained pause/resume gate.
    """
    ru_maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        return ru_maxrss  # already bytes on macOS
    return ru_maxrss * 1024  # kilobytes on Linux and most other platforms


async def memory_aware_chunk_stream(
    items: Iterator[T],
    chunk_size: int,
    memory_ceiling: int = MEMORY_CEILING,
) -> AsyncIterator[List[T]]:
    """Async wrapper around `chunk_stream` enforcing the memory ceiling.

    Implements design.md Algorithm C's "Memory Ceiling Enforcement": before
    yielding each chunk produced by the pure `chunk_stream` generator, checks
    current process memory usage. If usage exceeds `memory_ceiling * 0.9`,
    dispatch of the chunk is paused (looping on `asyncio.sleep(1)`) until
    usage drops back below `memory_ceiling * 0.8`, at which point the chunk
    is yielded and the next chunk is produced.

    This is a lightweight pause/resume gate in front of `chunk_stream`, not a
    full prefetch-queue rewrite — `chunk_stream` remains the pure,
    synchronous partitioning function (Property 1); this wrapper only adds
    the memory-aware pacing described in Algorithm C.
    """
    pause_ceiling = memory_ceiling * 0.9
    resume_ceiling = memory_ceiling * 0.8

    for chunk in chunk_stream(items, chunk_size):
        usage = get_process_memory_bytes()
        if usage > pause_ceiling:
            print(
                f"[dispatcher] memory ceiling exceeded "
                f"({usage} bytes > {pause_ceiling:.0f} bytes); "
                f"pausing dispatch..."
            )
            while usage > resume_ceiling:
                await asyncio.sleep(1)
                usage = get_process_memory_bytes()
            print(
                f"[dispatcher] memory usage recovered "
                f"({usage} bytes <= {resume_ceiling:.0f} bytes); resuming dispatch"
            )
        yield chunk


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python -m app.services.dispatcher <file_path>")
        sys.exit(1)

    path = sys.argv[1]
    chunks = list(chunk_stream(stream_prompt_items(path), CHUNK_SIZE))
    print(f"chunks: {len(chunks)}")
    for i, c in enumerate(chunks):
        print(f"  chunk {i}: {len(c)} items")
