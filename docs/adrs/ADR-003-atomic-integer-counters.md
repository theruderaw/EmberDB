# ADR-003: Atomic integer counters over byte values

- Status: Implemented (retrospective; historical approval and rationale not independently established)
- Recorded: 2026-11-29
- Decision owner: @theruderaw
- Implementation baseline: [`486ea08`](https://github.com/theruderaw/EmberDB/commit/486ea08a1102f4a6747906c7932d16e6cc659980)

## Context

Counter operations must avoid lost updates when multiple clients mutate a key.

## Decision (as implemented)

Perform INCR and DECR under the store write lock; interpret live values as UTF-8 signed decimal i64, default missing or expired keys to zero, check arithmetic overflow, and store the decimal representation as bytes. Invalid values and overflow return 400 without replacing the value.

## Consequences and limitations

Single-key counter updates are atomic; counters are not a separate native storage type. This does not establish multi-key atomicity, transaction rollback or exactly-once delivery.

## Implementation evidence

- [`src/store.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/store.rs)
- [`src/command.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/command.rs)
- [`tests/counter_integration.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/counter_integration.rs)
