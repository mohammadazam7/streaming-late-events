"""Tumbling event-time windows closed by a watermark.

Events carry the time they happened (event time), which is not the order they arrive
in: a phone that was offline sends its clicks minutes later. Counting by arrival time
puts those clicks in the wrong minute; counting by event time means a window can only
be closed once no more of its events are expected.

The watermark is that promise: the largest event time seen so far minus an allowed
lateness. A window ``[start, end)`` is final once the watermark reaches ``end``, and
its count is emitted then. An event whose window has already been emitted is late:
it is not added (the emitted result stays final) but kept on a side list, so how much
data a lateness setting throws away can be measured instead of guessed.

The trade-off is the whole point of the setting: a larger allowed lateness drops
fewer events but holds every result back for longer.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Event:
    key: str
    event_time: float  # seconds, when it happened
    arrival_time: float  # seconds, when the pipeline received it
    offset: int  # position in the source log


@dataclass(frozen=True, slots=True)
class WindowResult:
    key: str
    start: float
    end: float
    count: int
    emitted_at: float  # arrival time of the event whose watermark closed the window


class WindowError(ValueError):
    """The window settings or the input cannot give a meaningful result."""


class TumblingCounter:
    """Counts events per key in fixed, non-overlapping event-time windows."""

    def __init__(self, size: float, allowed_lateness: float = 0.0) -> None:
        if size <= 0:
            raise WindowError("the window size must be positive")
        if allowed_lateness < 0:
            raise WindowError("the allowed lateness cannot be negative")
        self.size = size
        self.allowed_lateness = allowed_lateness
        self.watermark = float("-inf")
        self.late: list[Event] = []
        self._open: dict[float, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self._max_event_time = float("-inf")

    def window_start(self, event_time: float) -> float:
        return (event_time // self.size) * self.size

    def add(self, event: Event) -> list[WindowResult]:
        """Count one event and return the windows its watermark closes, oldest first."""
        start = self.window_start(event.event_time)
        if start + self.size <= self.watermark:
            self.late.append(event)
        else:
            self._open[start][event.key] += 1
        self._max_event_time = max(self._max_event_time, event.event_time)
        self.watermark = max(self.watermark, self._max_event_time - self.allowed_lateness)
        return self._close(event.arrival_time)

    def flush(self, at: float) -> list[WindowResult]:
        """Close every open window, as at the end of a bounded input."""
        self.watermark = float("inf")
        return self._close(at)

    def _close(self, at: float) -> list[WindowResult]:
        done = sorted(start for start in self._open if start + self.size <= self.watermark)
        results: list[WindowResult] = []
        for start in done:
            counts = self._open.pop(start)
            results.extend(
                WindowResult(key, start, start + self.size, count, at)
                for key, count in sorted(counts.items())
            )
        return results


def run(
    events: Iterable[Event], size: float, allowed_lateness: float
) -> tuple[list[WindowResult], list[Event]]:
    """Feed events in arrival order, flush at the end, and return every window result
    and the late events that were left out."""
    counter = TumblingCounter(size, allowed_lateness)
    results: list[WindowResult] = []
    last = 0.0
    for event in events:
        last = event.arrival_time
        results.extend(counter.add(event))
    results.extend(counter.flush(last))
    return results, counter.late
