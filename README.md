# streaming-late-events

Counting events per minute sounds simple until the events arrive out of order. A phone
that was offline sends its clicks minutes later; a retried request lands after newer
ones. This project measures what a streaming job should do about that, with tumbling
event-time windows, a watermark, an allowed lateness and an exactly-once sink, in plain
Python with no broker needed for the tests.

## The question

How much lateness should a window wait for? Waiting longer keeps more of the late
events but holds every result back. The answer depends on the delay distribution, so
the tool measures it instead of picking a number.

## Method

- **Windows by event time.** Each event is counted in the window of when it happened
  (`late_events.windows.TumblingCounter`), not when it arrived.
- **Watermark.** The largest event time seen so far minus the allowed lateness. A
  window `[start, end)` is final, and its count emitted, once the watermark reaches
  `end`. An event whose window was already emitted is late: it is kept on a side list
  so the loss can be measured, and the emitted result stays final.
- **Exactly-once sink.** `late_events.sink.Pipeline` writes the emitted results, the
  open windows and the next source offset in one SQLite transaction. After a crash it
  restarts from that checkpoint, reads the uncommitted events again and produces the
  same table as a run that never crashed. The tests crash it at six different points,
  including just before and after a checkpoint.

## First result

`late-events` on 50,000 synthetic clicks over an hour, 5 keys, 60-second windows. Each
event's arrival lags its event time by an exponential delay: mean 1 s for 95% of
events and mean 120 s for the other 5% (clients that were offline). These delays are
made up to give a fast bulk and a long tail; they are not measured from a real system.

| Allowed lateness | Events dropped as late | Windows with a wrong count | Median wait after window end |
|---|---|---|---|
| 0 s | 5.07% | 98.3% | 0.4 s |
| 2 s | 4.06% | 98.3% | 2.3 s |
| 10 s | 3.64% | 98.3% | 10.3 s |
| 60 s | 2.29% | 95.7% | 60.4 s |
| 300 s | 0.31% | 37.7% | 300.4 s |

- **Waiting buys little until it matches the tail.** Going from 0 to 10 seconds keeps
  only 1.4% more of the events, because the fast 95% are mostly on time already and
  the stragglers are minutes late. It takes 300 seconds, more than twice the
  stragglers' mean delay, to get the loss under 1%.
- **Almost every window is a little wrong.** With about 170 events per window, losing
  any one of them makes the count wrong, so even 2.3% dropped leaves 96% of windows off
  by at least one. Whether that matters depends on what reads the counts; a dashboard
  can live with it, billing cannot.
- **The wait is the lateness.** Results come out about one allowed lateness after the
  window ends, as the design says they should.

Measured on one CPU of a Linux x86_64 machine, Python 3.12; the run takes under a second.

## Fixing results later instead of waiting

Waiting is not the only answer. With a correction horizon the job emits each window
after a short allowed lateness, keeps its count for the horizon, and turns a late
event for it into a correction (the window's new count) instead of dropping it.
`late-events --lateness 2 --correct 0 60 300 900`, same 50,000 clicks:

| Correction horizon | Events dropped | Corrections emitted | Median wait for the first result |
|---|---|---|---|
| 0 s | 4.06% | 0 | 2.3 s |
| 60 s | 2.25% | 904 | 2.3 s |
| 300 s | 0.31% | 1,877 | 2.3 s |
| 900 s | 0.00% | 2,028 | 2.3 s |

A 300-second horizon loses as little as a 300-second allowed lateness (0.31%), but the
first results still come out 2.3 seconds after each window, not 300. The price is
1,877 corrections, one for every 27 events, so whatever reads the results has to
accept updates.

The exactly-once sink writes them too. `Pipeline(..., correction_horizon=300)` stores
each correction as a numbered revision of its window, in the same transaction as the
results and the source offset, and keeps the windows still open to correction in its
checkpoint. `final_counts()` reads every window at its latest revision. The tests crash
it at three points and check that the restarted run ends with the same final counts,
and that with a long enough horizon the final counts add up to every event.

## Run it

```bash
pip install -e ".[dev]"
late-events --events 50000 --window 60 --lateness 0 2 10 60 300
pytest
```

## Honest limits

- The events are synthetic, with a delay distribution chosen by hand. Real delays
  should be measured from a real source before choosing a lateness.
- One process and an in-memory log stand in for a broker. The checkpoint idea is the
  one Kafka transactions and Flink use, but this is not a Kafka client yet.
- Corrections are rows to apply, not retractions a downstream sum can subtract; a
  reader has to take each window's latest revision.
