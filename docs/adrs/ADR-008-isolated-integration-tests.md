# ADR-008: Isolated integration tests and CI

- Status: Implemented (retrospective; historical approval and rationale not independently established)
- Recorded: 2026-11-29
- Decision owner: @theruderaw
- Implementation baseline: [`486ea08`](https://github.com/theruderaw/EmberDB/commit/486ea08a1102f4a6747906c7932d16e6cc659980)

## Context

Integration tests exercise real server processes without sharing developer persistence or configuration.

## Decision (as implemented)

Give each isolated server invocation a temporary working directory, generated JSON configuration, separate snapshot path and empty dotenv file. Remove inherited server setting overrides and explicitly set EMBERDB_CONFIG_PATH. CI runs formatting, locked Clippy with warnings denied and locked all-target tests on main pushes and PRs targeting main.

## Consequences and limitations

Test isolation reduces configuration and snapshot interference. The CI workflow defines checks but does not itself prove a particular run passed; no tests were executed during this ADR reconstruction.

## Implementation evidence

- [`tests/common/mod.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/common/mod.rs)
- [`tests/tcp_integration.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/tcp_integration.rs)
- [`tests/persistence_integration.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/persistence_integration.rs)
- [`tests/counter_integration.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/counter_integration.rs)
- [`tests/ttl_integration.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/ttl_integration.rs)
- [`tests/shutdown_integration.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/shutdown_integration.rs)
- [`.github/workflows/ci.yml`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/.github/workflows/ci.yml)
