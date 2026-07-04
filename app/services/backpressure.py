"""Backpressure Controller: exponential backoff with jitter.

Implements Algorithm B from design.md:

    compute_delay(attempt):
      base = min(BASE_DELAY * (2 ** attempt), MAX_DELAY)
      jitter = random.uniform(0, JITTER_FACTOR * base)
      return base + jitter
"""

import random

from app.config import BASE_DELAY, JITTER_FACTOR, MAX_DELAY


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


if __name__ == "__main__":
    for n in range(5):
        print(f"attempt {n}: {compute_delay(n):.3f}s")
