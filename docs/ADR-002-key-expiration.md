# ADR-002: Key expiration and TTL semantics

- Status: Implemented (retrospective; historical approval and rationale not independently established)
- Recorded: 2026-11-29
- Decision owner: @theruderaw
- Implementation baseline: [`486ea08`](https://github.com/theruderaw/EmberDB/commit/486ea08a1102f4a6747906c7932d16e6cc659980)

## Context

Stored entries can have a limited lifetime.

## Decision (as implemented)

Represent expiration using optional monotonic Instant deadlines in memory. Lazily remove expired entries during access; expired entries are treated as missing. EXPIRE with nonpositive seconds deletes an existing live entry. TTL returns -2 for missing, -1 for persistent and whole remaining seconds otherwise. SET clears TTL; successful counter updates preserve TTL for live entries.

## Consequences and limitations

Expiration does not require a background sweeper, so unaccessed expired entries can remain allocated. No eviction policy is implemented. Snapshot timestamps use wall-clock time as described in ADR-004.

## Implementation evidence

- [`src/store.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/store.rs)
- [`src/command.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/command.rs)
- [`tests/ttl_integration.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/ttl_integration.rs)
