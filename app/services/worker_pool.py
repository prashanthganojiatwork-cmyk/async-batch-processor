"""Worker Pool: bounded concurrency execution over a chunk of PromptItems.

Implements the mechanical concurrency-bound primitive from design.md's LLD
(Worker Pool) and Algorithm A's "reduce_semaphore"/"expand_semaphore" resize
mechanics, plus the adaptive layer on top: `signal_throttle()` /
`signal_recovery()` implement Algorithm A's threshold-based halving and
windowed linear recovery (task 8.3).

Property 2 (Concurrency Bound Invariant): for any workload of N tasks
submitted with a configured maximum concurrency of M, the number of
simultaneously active tasks SHALL never exceed M. This is guaranteed here
by acquiring a semaphore slot before each `backpressure_controller.execute`
call and releasing it immediately after, regardless of success/failure.
"""

import asyncio
import time
from typing import List, Optional

import httpx

from app.config import (
    MIN_CONCURRENCY,
    RECOVERY_STEP,
    RECOVERY_WINDOW_SECONDS,
    THROTTLE_THRESHOLD,
    THROTTLE_WINDOW_SECONDS,
)
from app.models.prompt import PromptItem
from app.models.results import ChunkResult, FailureRecord, InferenceResult
from app.services.backpressure import BackpressureController


class WorkerPool:
    """Bounds simultaneous active inference calls via an asyncio.Semaphore.

    Concurrency can be resized at runtime via `adjust_concurrency`, clamped
    to `[1, max_concurrency]` where `max_concurrency` is the value the pool
    was constructed with. Resizing uses a counter-based approach rather
    than mutating `asyncio.Semaphore`'s private internals: shrinking
    acquires-and-holds the excess permits (never releasing them back until
    a later expansion), and expanding releases the held permits.
    """

    def __init__(self, max_concurrency: int) -> None:
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        self._max_concurrency = max_concurrency
        self._current_concurrency = max_concurrency
        self._semaphore = asyncio.Semaphore(max_concurrency)
        # Reservation tasks represent permits withheld from circulation to
        # enforce a shrunken limit. Each task is `await semaphore.acquire()`;
        # while pending it holds no permit yet (cancel is free); once done
        # it holds a permit until explicitly released back on expansion.
        self._reservations: List["asyncio.Task[bool]"] = []

        # Adaptive layer (design.md Algorithm A / task 8.3).
        # Timestamps (monotonic) of throttle signals within the current
        # detection window; pruned lazily on each signal_throttle() call.
        self._throttle_timestamps: List[float] = []
        # Monotonic time of the most recent concurrency-reducing throttle
        # event; gates recovery (None until the first throttle occurs).
        self._last_throttle_time: Optional[float] = None

    @property
    def current_concurrency(self) -> int:
        """The effective concurrency limit currently in force."""
        return self._current_concurrency

    @property
    def max_concurrency(self) -> int:
        """The concurrency ceiling configured at construction time."""
        return self._max_concurrency

    def adjust_concurrency(self, new_limit: int) -> None:
        """Resize the effective concurrency bound, clamped to [1, max_concurrency].

        Per design.md Algorithm A, shrinking must not cancel in-flight
        tasks; it should simply stop issuing new ones by withholding
        permits from the semaphore. This is implemented by scheduling
        reservation tasks that each acquire one permit and hold it (never
        releasing) until a later expansion gives it back. Expanding first
        cancels any reservations that haven't yet acquired a permit (free,
        since they hold nothing), then releases permits held by completed
        reservations.

        `current_concurrency` reflects the intended limit immediately;
        actual enforcement of a shrink may lag slightly until in-flight
        work frees up permits for the reservations to acquire, matching
        the design's "don't cancel in-flight tasks" guidance.
        """
        clamped = max(1, min(new_limit, self._max_concurrency))
        delta = clamped - self._current_concurrency
        self._current_concurrency = clamped
        if delta == 0:
            return

        if delta < 0:
            # Shrink: reserve `-delta` permits without releasing them.
            for _ in range(-delta):
                reservation: "asyncio.Task[bool]" = asyncio.ensure_future(
                    self._semaphore.acquire()
                )
                self._reservations.append(reservation)
            return

        # Expand: give back `delta` permits, preferring to cancel
        # not-yet-acquired reservations (no permit consumed) before
        # releasing permits held by already-completed reservations.
        remaining = delta
        still_reserved: List["asyncio.Task[bool]"] = []
        for task in self._reservations:
            if remaining <= 0:
                still_reserved.append(task)
                continue
            if task.done():
                if not task.cancelled():
                    self._semaphore.release()
                remaining -= 1
            else:
                task.cancel()
                remaining -= 1
        self._reservations = still_reserved

    def signal_throttle(self) -> None:
        """Record a throttle (429) signal; halve concurrency at threshold.

        Per design.md Algorithm A: counts signals within a sliding window of
        `THROTTLE_WINDOW_SECONDS`. Once `THROTTLE_THRESHOLD` signals have
        landed within that window, halves `current_concurrency` (bounded by
        `MIN_CONCURRENCY`), resets the counter, and records the throttle
        time so `maybe_recover`/`signal_recovery` withhold ramp-up until
        `RECOVERY_WINDOW_SECONDS` have passed with no further throttling.

        Safe to pass directly as the `signal_throttle` callable expected by
        `BackpressureController.__init__`.
        """
        now = time.monotonic()
        self._throttle_timestamps.append(now)
        # Prune timestamps outside the detection window.
        cutoff = now - THROTTLE_WINDOW_SECONDS
        self._throttle_timestamps = [
            t for t in self._throttle_timestamps if t >= cutoff
        ]

        # Any throttle signal postpones recovery eligibility.
        self._last_throttle_time = now

        if len(self._throttle_timestamps) >= THROTTLE_THRESHOLD:
            new_limit = max(
                int(self._current_concurrency * 0.5), MIN_CONCURRENCY
            )
            self.adjust_concurrency(new_limit)
            self._throttle_timestamps = []

    def signal_recovery(self) -> None:
        """Record a recovery signal (a successful call after throttling).

        Delegates to `maybe_recover`, which only expands concurrency if
        `RECOVERY_WINDOW_SECONDS` have elapsed since the last throttle
        event. Safe to pass directly as the `signal_recovery` callable
        expected by `BackpressureController.__init__`.
        """
        self.maybe_recover()

    def maybe_recover(self) -> None:
        """Ramp concurrency back up if the recovery window has elapsed.

        No-op if no throttle has ever occurred, if concurrency is already
        at `max_concurrency`, or if fewer than `RECOVERY_WINDOW_SECONDS`
        have passed since the last throttle event. Otherwise expands
        `current_concurrency` by `RECOVERY_STEP`, bounded by
        `max_concurrency`, and updates the last-throttle marker to the
        current time so subsequent ramp steps are also spaced by the
        recovery window (linear ramp per Algorithm A).
        """
        if self._last_throttle_time is None:
            return
        if self._current_concurrency >= self._max_concurrency:
            return

        now = time.monotonic()
        if now - self._last_throttle_time < RECOVERY_WINDOW_SECONDS:
            return

        new_limit = min(
            self._current_concurrency + RECOVERY_STEP, self._max_concurrency
        )
        self.adjust_concurrency(new_limit)
        # Space out the next ramp step by the recovery window, unless we've
        # reached max_concurrency (no further ramping needed).
        self._last_throttle_time = (
            None if new_limit >= self._max_concurrency else now
        )

    async def process_chunk(
        self,
        chunk: List[PromptItem],
        backpressure_controller: BackpressureController,
        http_client: httpx.AsyncClient,
        chunk_index: int = 0,
    ) -> ChunkResult:
        """Process every item in `chunk` concurrently, bounded by the semaphore.

        Each item acquires a semaphore slot before invoking
        `backpressure_controller.execute(item, http_client)` and releases it
        immediately after (success or failure), guaranteeing that no more
        than `current_concurrency` inference calls are active at once.
        """

        async def _run_one(item: PromptItem):
            async with self._semaphore:
                return await backpressure_controller.execute(item, http_client)

        results = await asyncio.gather(*(_run_one(item) for item in chunk))

        successes: List[InferenceResult] = []
        failures: List[FailureRecord] = []
        for result in results:
            if isinstance(result, InferenceResult):
                successes.append(result)
            else:
                failures.append(result)

        return ChunkResult(
            chunk_index=chunk_index, successes=successes, failures=failures
        )


if __name__ == "__main__":

    async def _main() -> None:
        import respx
        from httpx import Response

        endpoint_url = "https://mock-inference.local/v1/infer"

        with respx.mock(assert_all_called=False) as mock_router:
            mock_router.post(endpoint_url).mock(
                return_value=Response(
                    200, json={"response": "mocked reply", "token_count": 2}
                )
            )

            pool = WorkerPool(max_concurrency=3)
            # Wire signal_throttle/signal_recovery into the controller, as
            # they would be wired by the Job Manager/dispatcher.
            controller = BackpressureController(
                endpoint_url=endpoint_url,
                signal_throttle=pool.signal_throttle,
                signal_recovery=pool.signal_recovery,
            )

            chunk = [
                PromptItem(index=i, prompt=f"prompt {i}", parameters={})
                for i in range(5)
            ]

            async with httpx.AsyncClient() as client:
                result = await pool.process_chunk(chunk, controller, client)

            print(f"current_concurrency={pool.current_concurrency}")
            print(result.model_dump_json(indent=2))

    async def _demo_adaptive_concurrency() -> None:
        """Demo Algorithm A wiring: simulate 429s then a recovery window."""
        pool = WorkerPool(max_concurrency=8)
        print("\n--- adaptive concurrency demo ---")
        print(f"initial current_concurrency={pool.current_concurrency}")

        # Simulate THROTTLE_THRESHOLD consecutive 429s within the window ->
        # expect concurrency to halve (8 -> 4).
        for _ in range(3):
            pool.signal_throttle()
        print(
            f"after {3} throttle signals: current_concurrency="
            f"{pool.current_concurrency} (expected halved to 4)"
        )

        # More 429s -> halve again (4 -> 2, clamped at MIN_CONCURRENCY).
        for _ in range(3):
            pool.signal_throttle()
        print(
            f"after 3 more throttle signals: current_concurrency="
            f"{pool.current_concurrency} (expected halved/clamped)"
        )

        # Simulate the recovery window having elapsed by back-dating the
        # last throttle marker, then signal recovery -> expect ramp-up.
        pool._last_throttle_time = time.monotonic() - RECOVERY_WINDOW_SECONDS - 1
        pool.signal_recovery()
        print(
            f"after recovery window elapsed + signal_recovery: "
            f"current_concurrency={pool.current_concurrency} (expected to ramp up)"
        )

    asyncio.run(_main())
    asyncio.run(_demo_adaptive_concurrency())
