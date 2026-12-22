import itertools

import pytest

from late_events.cli import main, tradeoff
from late_events.simulate import clicks


def test_more_lateness_drops_fewer_events_and_waits_longer() -> None:
    rows = tradeoff(clicks(5000, seed=0), 60, [0, 10, 300])
    dropped = [r[1] for r in rows]
    waits = [r[3] for r in rows]
    assert dropped == sorted(dropped, reverse=True) and dropped[-1] < dropped[0]
    assert waits == sorted(waits)


def test_the_command_prints_one_row_per_setting(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--events", "2000", "--lateness", "0", "30"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "60 s windows" and len(lines) == 4
    assert main(["--events", "0"]) == 2


def test_clicks_are_in_arrival_order_and_numbered() -> None:
    events = clicks(100, seed=4)
    assert [e.offset for e in events] == list(range(100))
    assert all(a.arrival_time <= b.arrival_time for a, b in itertools.pairwise(events))
    assert all(e.arrival_time >= e.event_time for e in events)
    with pytest.raises(ValueError, match="straggler_share"):
        clicks(1, straggler_share=2)


def test_correction_horizons_trade_drops_for_corrections(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from late_events.cli import with_corrections

    rows = with_corrections(clicks(5000, seed=0), 60, 2, [0, 300])
    (_, dropped_none, fixes_none, wait_none), (_, dropped_long, fixes_long, wait_long) = rows
    assert fixes_none == 0 and fixes_long > 0 and dropped_long < dropped_none
    assert wait_long == wait_none  # first results are not held back
    assert main(["--events", "1000", "--lateness", "2", "--correct", "0", "60"]) == 0
    assert capsys.readouterr().out.startswith("allowed lateness 2 s")
    assert main(["--events", "10", "--correct", "-1"]) == 2


def test_more_stragglers_drop_more_at_the_same_lateness(
    capsys: pytest.CaptureFixture[str],
) -> None:
    few = tradeoff(clicks(5000, seed=1, straggler_share=0.01), 60, [10])[0][1]
    many = tradeoff(clicks(5000, seed=1, straggler_share=0.20), 60, [10])[0][1]
    assert many > few
    assert main(["--events", "2000", "--lateness", "10", "--stragglers", "0.2"]) == 0
    assert capsys.readouterr().out.startswith("60 s windows")
    assert main(["--events", "100", "--stragglers", "1.5"]) == 2
    assert "--stragglers" in capsys.readouterr().out
