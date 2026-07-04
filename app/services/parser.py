"""Streaming file parser for batch input files.

Implements the File Parsing Strategy from design.md (LLD "Chunk Dispatcher" /
Algorithm C): batch files are streamed via `ijson.items()` for O(1) memory
regardless of file size, with a fallback to `json.load()` for files under a
small size threshold where the simplicity/speed tradeoff is acceptable.

Error classification follows design.md's Error Handling table:
    - Missing file            -> FileNotFoundError
    - Malformed JSON           -> MalformedJSONError (captures parse location)
    - Empty array              -> EmptyBatchError
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any, Dict, Iterator

import ijson

from app.config import DEFAULT_MODEL
from app.models import PromptItem

# Files at or under this size (bytes) are parsed via json.load() for
# simplicity/speed; larger files stream via ijson to bound memory usage.
# Per design.md: "Falls back gracefully to json.load() for files under a
# threshold (e.g., 10MB)."
SIZE_THRESHOLD_BYTES: int = 10 * 1024 * 1024  # 10MB


class MalformedJSONError(Exception):
    """Raised when the batch file is not valid JSON.

    Captures the parse location (line/column, or byte offset when only that
    is available) to satisfy the "422 with parse location" requirement from
    design.md's Error Handling table.
    """

    def __init__(self, message: str, line: int | None = None, column: int | None = None) -> None:
        self.line = line
        self.column = column
        location = f" (line {line}, column {column})" if line is not None else ""
        super().__init__(f"{message}{location}")


class EmptyBatchError(Exception):
    """Raised when the batch file parses to a JSON array with zero items."""


def _item_to_prompt_item(index: int, raw_item: Dict[str, Any]) -> PromptItem:
    """Build a PromptItem from a raw dict, assigning its 0-based index."""
    return PromptItem(
        index=index,
        prompt=raw_item["prompt"],
        model=raw_item.get("model", DEFAULT_MODEL),
        parameters=raw_item.get("parameters", {}),
    )


def stream_prompt_items(file_path: str) -> Iterator[PromptItem]:
    """Stream `PromptItem` records from a batch JSON file.

    Uses `ijson.items(f, "item")` for O(1)-memory streaming (design.md
    Algorithm C), falling back to `json.load()` for files under
    `SIZE_THRESHOLD_BYTES` for simplicity/speed. Either way, items are
    yielded one at a time with the same external (iterator) interface.

    Args:
        file_path: Path to the batch JSON file (must be a top-level array).

    Yields:
        PromptItem instances, `index` set to the item's 0-based position.

    Raises:
        FileNotFoundError: If `file_path` does not exist.
        MalformedJSONError: If the file is not valid JSON.
        EmptyBatchError: If the parsed array contains zero items.
    """
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Batch file not found: {file_path}")

    file_size = os.path.getsize(file_path)

    if file_size <= SIZE_THRESHOLD_BYTES:
        with open(file_path, "r", encoding="utf-8") as f:
            try:
                raw_items = json.load(f)
            except json.JSONDecodeError as exc:
                raise MalformedJSONError(exc.msg, line=exc.lineno, column=exc.colno) from exc

        if not isinstance(raw_items, list) or len(raw_items) == 0:
            raise EmptyBatchError(f"Batch file contains no items: {file_path}")

        for index, raw_item in enumerate(raw_items):
            yield _item_to_prompt_item(index, raw_item)
        return

    # Large-file path: stream via ijson to bound memory usage.
    count = 0
    with open(file_path, "rb") as f:
        try:
            for index, raw_item in enumerate(ijson.items(f, "item")):
                count += 1
                yield _item_to_prompt_item(index, raw_item)
        except ijson.JSONError as exc:
            offset = getattr(exc, "pos", None)
            raise MalformedJSONError(str(exc), line=None, column=offset) from exc

    if count == 0:
        raise EmptyBatchError(f"Batch file contains no items: {file_path}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python -m app.services.parser <file_path>")
        sys.exit(1)

    path = sys.argv[1]
    try:
        item_count = sum(1 for _ in stream_prompt_items(path))
        print(item_count)
    except FileNotFoundError as exc:
        print(f"FileNotFoundError: {exc}")
        sys.exit(1)
    except MalformedJSONError as exc:
        print(f"MalformedJSONError: {exc}")
        sys.exit(1)
    except EmptyBatchError as exc:
        print(f"EmptyBatchError: {exc}")
        sys.exit(1)
