import pytest

from late_events.windows import Event, TumblingCounter, WindowError, run


def ev(key: str, t: float, arrived: float, offset: int = 0) -> Event:
    return Event(key, t, arrived, offset)


def test_a_window_closes_when_the_watermark_passes_its_end() -> None:
    counter = TumblingCounter(size=10, allowed_lateness=0)
    assert counter.add(ev("a", 1, 1)) == []
    assert counter.add(ev("a", 9, 9)) == []
    closed = counter.add(ev("a", 10, 10))
    assert [(r.key, r.start, r.end, r.count, r.emitted_at) for r in closed] == [("a", 0, 10, 2, 10)]


def test_allowed_lateness_keeps_an_out_of_order_event() -> None:
    strict = TumblingCounter(size=10, allowed_lateness=0)
    lenient = TumblingCounter(size=10, allowed_lateness=5)
    for counter in (strict, lenient):
        counter.add(ev("a", 1, 1))
        counter.add(ev("a", 12, 12))
        counter.add(ev("a", 8, 13))  # happened in the first window, arrived after 12
    assert [e.event_time for e in strict.late] == [8]
    assert lenient.late == []
    assert [(r.start, r.count) for r in lenient.flush(20) if r.start == 0] == [(0, 2)]


def test_run_counts_every_event_when_lateness_covers_the_largest_delay() -> None:
    events = [ev("a", 5, 30, 0), ev("b", 1, 31, 1), ev("a", 25, 32, 2), ev("a", 2, 33, 3)]
    results, late = run(events, size=10, allowed_lateness=100)
    assert late == []
    assert [(r.key, r.start, r.count) for r in results] == [
        ("a", 0, 2),
        ("b", 0, 1),
        ("a", 20, 1),
    ]
    _, dropped = run(events, size=10, allowed_lateness=0)
    assert [e.offset for e in dropped] == [3]


def test_bad_settings_are_refused() -> None:
    with pytest.raises(WindowError, match="positive"):
        TumblingCounter(size=0)
    with pytest.raises(WindowError, match="negative"):
        TumblingCounter(size=1, allowed_lateness=-1)


def test_a_late_event_inside_the_horizon_corrects_the_emitted_count() -> None:
    counter = TumblingCounter(size=10, allowed_lateness=0, correction_horizon=20)
    counter.add(ev("a", 1, 1))
    emitted = counter.add(ev("a", 12, 12))
    assert [(r.start, r.count) for r in emitted] == [(0, 1)]
    counter.add(ev("a", 8, 15))  # window [0, 10) already emitted, watermark 12 < 30
    assert counter.late == []
    assert [(c.key, c.start, c.count, c.emitted_at) for c in counter.corrections] == [
        ("a", 0, 2, 15)
    ]
    counter.add(ev("a", 31, 31))  # watermark 31 passes 10 + 20: the window is forgotten
    counter.add(ev("a", 9, 32))
    assert [e.event_time for e in counter.late] == [9]


def test_corrections_and_late_events_together_account_for_every_event() -> None:
    from late_events.simulate import clicks
    from late_events.windows import Correction

    events = clicks(3000, span=900, seed=5)
    fixes: list[Correction] = []
    results, late = run(
        events, size=60, allowed_lateness=2, correction_horizon=300, corrections=fixes
    )
    assert sum(r.count for r in results) + len(fixes) + len(late) == len(events)
    with pytest.raises(WindowError, match="horizon"):
        TumblingCounter(size=1, correction_horizon=-1)
