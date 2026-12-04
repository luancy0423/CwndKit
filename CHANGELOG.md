# Changelog

Changes follow [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Changed

- Build releases from declarative project metadata. The release checkout carries the benchmark figure and scripts for regenerating observations.

- CLI batch output defaults to metadata. Pass `--include-data` to emit response bodies.

### Fixed

- Preserve elapsed-time accounting across wall-clock adjustments. Honor provider cooldown floors and terminal billing signals.
- Validate window utilization before growth, decay idle capacity, and record broker-owned attempt expiry.

## [0.1.0] - 2026-12-04

### Added

- Async HTTP and OpenAI-compatible SSE clients with account and model windows, retry budgets and application validation.
- SQLite attempt accounting, token reservations, crash recovery and diagnostics.
- Local broker, JSONL CLI, Python and Node examples, simulator, benchmarks and Codex integration skill.

[Unreleased]: https://github.com/luancy0423/CwndKit/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/luancy0423/CwndKit/releases/tag/v0.1.0
