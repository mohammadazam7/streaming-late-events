"""Synthetic click streams whose arrival lags behind event time.

Most events arrive within a second or two of happening; a minority come from clients
that were offline and arrive much later. Each event's delay is drawn from a mixture:
with probability ``1 - straggler_share`` an exponential with mean ``fast_mean``
seconds, otherwise an exponential with mean ``slow_mean`` seconds. The numbers are made
up to give a realistic shape (a fast bulk and a long tail), not taken from any system.
"""

from __future__ import annotations

import random

from late_events.windows import Event


def clicks(
    n: int,
    *,
    keys: int = 5,
    span: float = 3600.0,
    fast_mean: float = 1.0,
    slow_mean: float = 120.0,
    straggler_share: float = 0.05,
    seed: int = 0,
) -> list[Event]:
    """``n`` events with event times spread over ``span`` seconds, in arrival order,
    numbered by their position in that order."""
    if n < 0 or keys < 1 or span <= 0:
        raise ValueError("need n >= 0, keys >= 1 and a positive span")
    if not 0 <= straggler_share <= 1:
        raise ValueError("straggler_share must be between 0 and 1")
    rng = random.Random(seed)
    raw = []
    for _ in range(n):
        happened = rng.uniform(0, span)
        mean = slow_mean if rng.random() < straggler_share else fast_mean
        raw.append((happened + rng.expovariate(1 / mean), happened, f"page-{rng.randrange(keys)}"))
    raw.sort()
    return [Event(key, happened, arrived, i) for i, (arrived, happened, key) in enumerate(raw)]
