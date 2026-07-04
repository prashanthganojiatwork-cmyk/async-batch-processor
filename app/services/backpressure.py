"""Backpressure Controller: exponential backoff with jitter.

Implements Algorithm B from design.md:

    compute_delay(attempt):
      base = min(BASE_DELAY * (2 ** attempt), MAX_DELAY)
      jitter = random.uniform(0, JITTER_FACTOR * base)
      return base + jitter
"""

import asyncio
import random
import time
from typing import Callable, Optional, Union

import httpx

from app.config import BASE_DELAY, JITTER_FACTOR, MAX_DELAY, MAX_RETRIES
from app.models.enums import ErrorType
from app.models.prompt import PromptItem
from app.models.results import FailureRecord, InferenceResult


def compute_delay(
    attempt: int,
    base_delay: float = BASE_DELAY,
    max_delay: float = MAX_DELAY,
    jitter_factor: float = JITTER_FACTOR,
) -> float:
    """Compute the exponential backoff delay (with jitter) for a retry attempt.

    Per design.md Algorithm B:
        base = min(base_delay * 2**attempt, max_delay)
        jitter = random.uniform(0, jitter_factor * base)
        return base + jitter

    Args:
        attempt: Zero-indexed retry attempt number.
        base_delay: Initial delay in seconds before exponential growth.
        max_delay: Upper bound on the base delay component, in seconds.
        jitter_factor: Fraction of `base` used as the upper bound for jitter.

    Returns:
        The total delay in seconds to wait before the next retry.
    """
    base = min(base_delay * (2**attempt), max_delay)
    jitter = random.uniform(0, jitter_factor * base)
    return base + jitter


def _noop() -> None:
    """Default no-op signal hook used when no Worker Pool is wired in."""


class BackpressureController:
    """Executes inference calls with retry/backoff per design.md Algorithm B.

    On 429, retries with exponential backoff + jitter and invokes
    ``signal_throttle()``. On 5xx (and connection/timeout errors), retries
    with the same backoff without signaling throttle. On a permanent 4xx
    (any non-429 4xx), fails immediately without retry. On success after
    at least one retry, invokes ``signal_recovery()`` so a Worker Pool's
    adaptive semaphore (task 8) can ramp concurrency back up.

    Note on error_type choice for permanent 4xx: design.md's `ErrorType`
    enum (rate_limit_exhausted, server_error, validation_error, timeout,
    internal_error) has no dedicated "client_error" value. A permanent 4xx
    from the inference endpoint is not a payload validation error (that is
    reserved for malformed PromptItem records caught before dispatch — task
    11.2), so `ErrorType.INTERNAL_ERROR` is used pragmatically here to mean
    "unrecoverable error returned by the endpoint, not a rate limit and not
    a retryable server error."
    """

    def __init__(
        self,
        endpoint_url: str,
        base_delay: float = BASE_DELAY,
        max_delay: float = MAX_DELAY,
        max_retries: int = MAX_RETRIES,
        jitter_factor: float = JITTER_FACTOR,
        signal_throttle: Optional[Callable[[], None]] = None,
        signal_recovery: Optional[Callable[[], None]] = None,
        api_key: Optional[str] = None,
    ) -> None:
        self.endpoint_url = endpoint_url
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.max_retries = max_retries
        self.jitter_factor = jitter_factor
        self.signal_throttle: Callable[[], None] = signal_throttle or _noop
        self.signal_recovery: Callable[[], None] = signal_recovery or _noop
        self.api_key = api_key

    async def execute(
        self, item: PromptItem, http_client: httpx.AsyncClient
    ) -> Union[InferenceResult, FailureRecord]:
        """Invoke the inference endpoint for `item`, retrying per Algorithm B.

        Returns an `InferenceResult` on success, or a `FailureRecord` on
        exhausted retries or a permanent (non-429) 4xx response.
        """
        # OpenAI-compatible Chat Completions request shape — matches
        # OpenAI, Together AI, and DigitalOcean's Gradient AI Platform
        # serverless inference endpoints, among most other providers.
        payload = {
            "model": item.model,
            "messages": [{"role": "user", "content": item.prompt}],
            **item.parameters,
        }
        headers = {"Authorization": f"Bearer {self.api_key}"} if self.api_key else None
        last_status: Optional[int] = None
        last_message: str = ""

        for attempt in range(self.max_retries + 1):
            start = time.monotonic()
            try:
                response = await http_client.post(
                    self.endpoint_url, json=payload, headers=headers
                )
            except (httpx.TimeoutException, httpx.ConnectError, httpx.ConnectTimeout):
                last_status = None
                last_message = "connection timeout or error"
                if attempt < self.max_retries:
                    delay = compute_delay(
                        attempt, self.base_delay, self.max_delay, self.jitter_factor
                    )
                    await self._sleep(delay)
                    continue
                return FailureRecord(
                    item_index=item.index,
                    error_type=ErrorType.TIMEOUT,
                    http_status=None,
                    message=last_message,
                    attempts=attempt + 1,
                )

            latency_ms = (time.monotonic() - start) * 1000

            if response.status_code == 200:
                if attempt > 0:
                    self.signal_recovery()
                return self._parse_success(item, response, latency_ms)

            last_status = response.status_code
            last_message = response.text

            if response.status_code == 429:
                self.signal_throttle()
                if attempt < self.max_retries:
                    delay = compute_delay(
                        attempt, self.base_delay, self.max_delay, self.jitter_factor
                    )
                    await self._sleep(delay)
                    continue
                return FailureRecord(
                    item_index=item.index,
                    error_type=ErrorType.RATE_LIMIT_EXHAUSTED,
                    http_status=last_status,
                    message=last_message,
                    attempts=attempt + 1,
                )

            if response.status_code >= 500:
                if attempt < self.max_retries:
                    delay = compute_delay(
                        attempt, self.base_delay, self.max_delay, self.jitter_factor
                    )
                    await self._sleep(delay)
                    continue
                return FailureRecord(
                    item_index=item.index,
                    error_type=ErrorType.SERVER_ERROR,
                    http_status=last_status,
                    message=last_message,
                    attempts=attempt + 1,
                )

            # Permanent 4xx (not 429) — no retry. See class docstring for
            # the ErrorType choice rationale.
            return FailureRecord(
                item_index=item.index,
                error_type=ErrorType.INTERNAL_ERROR,
                http_status=last_status,
                message=last_message,
                attempts=attempt + 1,
            )

        # Unreachable, but keeps type checkers satisfied.
        return FailureRecord(
            item_index=item.index,
            error_type=ErrorType.SERVER_ERROR,
            http_status=last_status,
            message=last_message or "max_retries_exhausted",
            attempts=self.max_retries + 1,
        )

    @staticmethod
    async def _sleep(delay: float) -> None:
        await asyncio.sleep(delay)

    @staticmethod
    def _parse_success(
        item: PromptItem, response: httpx.Response, latency_ms: float
    ) -> InferenceResult:
        """Build an InferenceResult from a 200 response.

        Parses the OpenAI-compatible Chat Completions response shape:
        `choices[0].message.content` for the text, and
        `usage.completion_tokens` for the token count. Falls back to the
        raw response text and a naive whitespace-split word count if the
        body is missing, malformed, or omits these fields (some
        OpenAI-compatible providers don't return `usage`).
        """
        text = response.text
        try:
            body = response.json()
        except ValueError:
            body = None

        if isinstance(body, dict):
            try:
                text = body["choices"][0]["message"]["content"]
            except (KeyError, IndexError, TypeError):
                pass

            usage = body.get("usage")
            if isinstance(usage, dict) and "completion_tokens" in usage:
                token_count = usage["completion_tokens"]
            else:
                token_count = len(str(text).split())
        else:
            token_count = len(text.split())

        return InferenceResult(
            item_index=item.index,
            response=text,
            model=item.model,
            latency_ms=latency_ms,
            token_count=token_count,
        )


if __name__ == "__main__":
    for n in range(5):
        print(f"attempt {n}: {compute_delay(n):.3f}s")
