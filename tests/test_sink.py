from pathlib import Path

import pytest

from late_events.simulate import clicks
from late_events.sink import Crash, Pipeline
from late_events.windows import run


@pytest.mark.parametrize("crash_at", [1, 49, 50, 51, 777, 1999])
def test_a_crash_and_restart_writes_each_window_exactly_once(tmp_path: Path, crash_at: int) -> None:
    log = clicks(2000, span=600, seed=3)
    clean = Pipeline(tmp_path / "clean.db", size=60, allowed_lateness=10)
    clean.process(log)
    expected = clean.results()

    crashed = Pipeline(tmp_path / "crash.db", size=60, allowed_lateness=10)
    with pytest.raises(Crash):
        crashed.process(log, crash_at=crash_at)
    crashed.close()
    restarted = Pipeline(tmp_path / "crash.db", size=60, allowed_lateness=10)
    assert restarted.next_offset <= crash_at
    restarted.process(log)
    assert restarted.results() == expected


def test_the_sink_matches_the_in_memory_run(tmp_path: Path) -> None:
    log = clicks(500, span=300, seed=1)
    pipeline = Pipeline(tmp_path / "out.db", size=30, allowed_lateness=5, every=7)
    pipeline.process(log)
    results, _ = run(log, size=30, allowed_lateness=5)
    assert pipeline.results() == sorted(
        ((r.key, r.start, r.end, r.count) for r in results), key=lambda r: (r[1], r[0])
    )


def test_a_finished_log_processed_again_adds_nothing(tmp_path: Path) -> None:
    log = clicks(300, span=200, seed=2)
    first = Pipeline(tmp_path / "out.db", size=20, allowed_lateness=0)
    first.process(log)
    before = first.results()
    first.close()
    again = Pipeline(tmp_path / "out.db", size=20, allowed_lateness=0)
    again.process(log)
    assert again.results() == before


@pytest.mark.parametrize("crash_at", [5, 120, 1500])
def test_corrections_survive_a_crash_exactly_once(tmp_path: Path, crash_at: int) -> None:
    log = clicks(2000, span=600, seed=7)
    clean = Pipeline(tmp_path / "clean.db", size=60, allowed_lateness=2, correction_horizon=300)
    clean.process(log)
    expected = clean.final_counts()

    crashed = Pipeline(tmp_path / "crash.db", size=60, allowed_lateness=2, correction_horizon=300)
    with pytest.raises(Crash):
        crashed.process(log, crash_at=crash_at)
    crashed.close()
    restarted = Pipeline(tmp_path / "crash.db", size=60, allowed_lateness=2, correction_horizon=300)
    restarted.process(log)
    assert restarted.final_counts() == expected


def test_final_counts_include_every_late_event_within_the_horizon(tmp_path: Path) -> None:
    log = clicks(2000, span=600, seed=7)
    pipeline = Pipeline(tmp_path / "out.db", size=60, allowed_lateness=2, correction_horizon=10_000)
    pipeline.process(log)
    assert sum(c for *_, c in pipeline.final_counts()) == len(log)
    revisions = pipeline.connection.execute("select max(revision) from corrections").fetchone()[0]
    assert revisions > 1
