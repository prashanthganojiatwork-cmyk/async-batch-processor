"""Worker Pool: bounded concurrency execution over a chunk of PromptItems.

Implements the mechanical concurrency-bound primitive from design.md's LLD
(Worker Pool) and Algorithm A's "reduce_semaphore"/"expand_semaphore" resize
mechanics. Adaptive signal_throttle()/signal_recovery() (THRESHOLD/
RECOVERY_WINDOW logic) is intentionally NOT implemented here — that is
task 8.3. This task provides only the resize primitive
(`adjust_concurrency`) plus bounded, concurrent chunk processing.

Property 2 (Concurrency Bound Invariant): for any workload of N tasks
submitted with a configured maximum concurrency of M, the number of
simultaneously active tasks SHALL never exceed M. This is guaranteed here
by acquiring a semaphore slot before each `backpressure_controller.execute`
call and releasing it immediately after, regardless of success/failure.
"""

import asyncio
from typing import List

import httpx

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
            controller = BackpressureController(endpoint_url=endpoint_url)

            chunk = [
                PromptItem(index=i, prompt=f"prompt {i}", parameters={})
                for i in range(5)
            ]

            async with httpx.AsyncClient() as client:
                result = await pool.process_chunk(chunk, controller, client)

            print(f"current_concurrency={pool.current_concurrency}")
            print(result.model_dump_json(indent=2))

    asyncio.run(_main())
