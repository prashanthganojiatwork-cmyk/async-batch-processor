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

import sys
from typing import Iterator, List, TypeVar

from app.config import CHUNK_SIZE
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


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python -m app.services.dispatcher <file_path>")
        sys.exit(1)

    path = sys.argv[1]
    chunks = list(chunk_stream(stream_prompt_items(path), CHUNK_SIZE))
    print(f"chunks: {len(chunks)}")
    for i, c in enumerate(chunks):
        print(f"  chunk {i}: {len(c)} items")
