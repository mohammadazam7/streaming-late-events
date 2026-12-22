"""late-events: how much an allowed lateness keeps, and what it costs in delay."""

from __future__ import annotations

import argparse
import statistics
from collections import Counter
from collections.abc import Sequence

from late_events.simulate import clicks
from late_events.windows import Correction, Event, run


def tradeoff(
    events: Sequence[Event], size: float, lateness: Sequence[float]
) -> list[tuple[float, float, float, float, float]]:
    """For each allowed lateness: share of events dropped as late, share of windows whose
    count is wrong, and the median and 95th percentile of how long after a window's end
    its result came out."""
    truth: Counter[tuple[str, float]] = Counter()
    for e in events:
        truth[(e.key, (e.event_time // size) * size)] += 1
    rows = []
    for allowed in lateness:
        results, late = run(events, size, allowed)
        got = {(r.key, r.start): r.count for r in results}
        wrong = sum(got.get(k, 0) != v for k, v in truth.items())
        waits = sorted(r.emitted_at - r.end for r in results if r.emitted_at >= r.end)
        p95 = waits[int(0.95 * (len(waits) - 1))] if waits else 0.0
        rows.append(
            (
                allowed,
                len(late) / len(events) if events else 0.0,
                wrong / len(truth) if truth else 0.0,
                statistics.median(waits) if waits else 0.0,
                p95,
            )
        )
    return rows


def format_tradeoff(rows: Sequence[tuple[float, ...]], size: float) -> str:
    lines = [
        f"{size:g} s windows",
        f"{'allowed lateness':>17}{'events dropped':>16}{'windows wrong':>15}"
        f"{'median wait':>13}{'p95 wait':>10}",
    ]
    for allowed, dropped, wrong, median, p95 in rows:
        lines.append(
            f"{allowed:>15g} s{dropped:>16.2%}{wrong:>15.1%}{median:>11.1f} s{p95:>8.1f} s"
        )
    return "\n".join(lines)


def with_corrections(
    events: Sequence[Event], size: float, lateness: float, horizons: Sequence[float]
) -> list[tuple[float, float, int, float]]:
    """For a fixed allowed lateness and each correction horizon: share of events still
    dropped, number of corrections emitted, and the median wait for the first result."""
    rows = []
    for horizon in horizons:
        fixes: list[Correction] = []
        results, late = run(events, size, lateness, horizon, fixes)
        waits = [r.emitted_at - r.end for r in results if r.emitted_at >= r.end]
        rows.append(
            (
                horizon,
                len(late) / len(events) if events else 0.0,
                len(fixes),
                statistics.median(waits) if waits else 0.0,
            )
        )
    return rows


def format_corrections(rows: Sequence[tuple[float, float, int, float]], lateness: float) -> str:
    lines = [
        f"allowed lateness {lateness:g} s, late events within the horizon become corrections",
        f"{'correction horizon':>19}{'events dropped':>16}{'corrections':>13}{'median wait':>13}",
    ]
    for horizon, dropped, fixes, median in rows:
        lines.append(f"{horizon:>17g} s{dropped:>16.2%}{fixes:>13,}{median:>11.1f} s")
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="late-events", description=__doc__)
    parser.add_argument("--events", type=int, default=50_000)
    parser.add_argument("--window", type=float, default=60.0, help="window size in seconds")
    parser.add_argument(
        "--lateness",
        type=float,
        nargs="+",
        default=[0, 2, 10, 60, 300],
        help="allowed lateness values to compare, in seconds",
    )
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument(
        "--stragglers",
        type=float,
        default=0.05,
        metavar="SHARE",
        help="share of events from clients that were offline (slow arrivals), 0 to 1",
    )
    parser.add_argument(
        "--correct",
        type=float,
        nargs="+",
        metavar="HORIZON",
        help="instead, keep the first allowed lateness and compare these correction horizons",
    )
    args = parser.parse_args(argv)
    if args.events < 1 or args.window <= 0 or min(args.lateness) < 0:
        print("late-events: need at least one event, a positive window and lateness >= 0")
        return 2
    if not 0 <= args.stragglers <= 1:
        print("late-events: --stragglers is a share between 0 and 1")
        return 2
    events = clicks(args.events, seed=args.seed, straggler_share=args.stragglers)
    if args.correct:
        if min(args.correct) < 0:
            print("late-events: correction horizons cannot be negative")
            return 2
        rows = with_corrections(events, args.window, args.lateness[0], args.correct)
        print(format_corrections(rows, args.lateness[0]))
        return 0
    print(format_tradeoff(tradeoff(events, args.window, args.lateness), args.window))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
