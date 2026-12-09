"""An exactly-once sink: results, window state and the source offset in one transaction.

A stream processor that crashes between writing a result and recording how far it has
read will, on restart, either read those events again and write the result twice, or
skip them and lose it. The fix used by Kafka transactions and Flink checkpoints is the
same idea: make the output and the read position one atomic write.

Here that write is a SQLite transaction holding three things: the window results
emitted since the last checkpoint, the counter's open windows and watermark, and the
offset of the next event to read. On restart the pipeline loads the state, seeks the
source to the offset, and carries on. Events after the last checkpoint are read again,
but their effect was never committed, so nothing is counted twice. The results table
has a primary key on (key, window start), so a second write of the same window would
fail loudly rather than pass unnoticed.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence
from pathlib import Path

from late_events.windows import Event, TumblingCounter, WindowResult

SCHEMA = """
create table if not exists results (
    key text not null,
    window_start real not null,
    window_end real not null,
    count integer not null,
    primary key (key, window_start)
);
create table if not exists checkpoint (
    id integer primary key check (id = 1),
    next_offset integer not null,
    state text not null
);
"""


class Crash(RuntimeError):
    """Raised by tests to stop the pipeline between two events, as a crash would."""


def _state(counter: TumblingCounter) -> str:
    return json.dumps(
        {
            "watermark": counter.watermark,
            "max_event_time": counter._max_event_time,
            "late": len(counter.late),
            "open": {repr(start): dict(keys) for start, keys in counter._open.items()},
        }
    )


def _restore(counter: TumblingCounter, text: str) -> int:
    state = json.loads(text)
    counter.watermark = float(state["watermark"])
    counter._max_event_time = float(state["max_event_time"])
    for start, keys in state["open"].items():
        for key, count in keys.items():
            counter._open[float(start)][key] = int(count)
    return int(state["late"])


class Pipeline:
    """Reads a log of events from a committed offset and writes window counts to SQLite."""

    def __init__(
        self, database: Path | str, size: float, allowed_lateness: float, every: int = 50
    ) -> None:
        if every < 1:
            raise ValueError("checkpoint at least every 1 event")
        self.connection = sqlite3.connect(database, isolation_level=None)
        self.connection.executescript(SCHEMA)
        self.counter = TumblingCounter(size, allowed_lateness)
        self.every = every
        self.late_before_restart = 0
        row = self.connection.execute("select next_offset, state from checkpoint").fetchone()
        self.next_offset = 0
        if row is not None:
            self.next_offset = int(row[0])
            self.late_before_restart = _restore(self.counter, row[1])
        self._pending: list[WindowResult] = []
        self._since = 0

    def process(self, log: Sequence[Event], crash_at: int | None = None) -> None:
        """Read the log from the committed offset to the end, then flush and commit.

        ``crash_at`` stops with ``Crash`` just before reading that offset, without
        committing what was read since the last checkpoint.
        """
        for event in log[self.next_offset :]:
            if crash_at is not None and event.offset == crash_at:
                raise Crash(f"stopped before offset {crash_at}")
            self._pending.extend(self.counter.add(event))
            self._since += 1
            if self._since >= self.every:
                self._commit(event.offset + 1)
        last = log[-1].arrival_time if log else 0.0
        self._pending.extend(self.counter.flush(last))
        self._commit(len(log))

    def _commit(self, next_offset: int) -> None:
        cursor = self.connection.cursor()
        cursor.execute("begin")
        try:
            cursor.executemany(
                "insert into results values (?, ?, ?, ?)",
                [(r.key, r.start, r.end, r.count) for r in self._pending],
            )
            cursor.execute(
                "insert or replace into checkpoint values (1, ?, ?)",
                (next_offset, _state(self.counter)),
            )
            cursor.execute("commit")
        except BaseException:
            cursor.execute("rollback")
            raise
        self.next_offset = next_offset
        self._pending = []
        self._since = 0

    def results(self) -> list[tuple[str, float, float, int]]:
        rows = self.connection.execute(
            "select key, window_start, window_end, count from results order by window_start, key"
        ).fetchall()
        return [(str(k), float(s), float(e), int(c)) for k, s, e, c in rows]

    def close(self) -> None:
        self.connection.close()
