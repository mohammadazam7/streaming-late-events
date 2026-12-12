# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[semantic versioning](https://semver.org/).

## [Unreleased]

### Added
- The exactly-once sink writes corrections as numbered revisions of their windows and
  keeps the windows open to correction in its checkpoint; `Pipeline.final_counts()`.
- A correction horizon: late events for recently emitted windows become corrections
  instead of being dropped; `late-events --correct HORIZON...` compares horizons.

## [0.1.0] - 2026-12-09

### Added
- Tumbling event-time windows closed by a watermark, with late events kept aside.
- An exactly-once SQLite sink that commits results, open windows and the source offset
  in one transaction, tested by crashing it at six points.
- `late-events`: the trade-off between allowed lateness, events dropped and delay, on
  synthetic clicks with a long tail of delays.
