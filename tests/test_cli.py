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
