# ADR-001: Binary key-value storage and synchronization

- Status: Implemented (retrospective; historical approval and rationale not independently established)
- Recorded: 2026-11-29
- Decision owner: @theruderaw
- Implementation baseline: [`486ea08`](https://github.com/theruderaw/EmberDB/commit/486ea08a1102f4a6747906c7932d16e6cc659980)

## Context

A shared in-memory database is the implemented foundation.

## Decision (as implemented)

Store keys and values as byte vectors in a single HashMap protected by an RwLock. Share the store across server workers. SET replaces the value and clears expiration; GET returns a copy; missing keys are ordinary results. GET and EXISTS acquire the write lock because they can remove expired entries.

## Consequences and limitations

Individual operations are synchronized; the global lock also serializes ordinary reads that perform lazy cleanup. No multi-key transaction, native collection types, namespaces or memory quota is implemented. A lock poisoning error is surfaced rather than ignored.

## Implementation evidence

- [`src/store.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/store.rs)
- [`src/command.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/command.rs)
- [`src/bin/ember-server.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/bin/ember-server.rs)
- [`tests/tcp_integration.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/tcp_integration.rs)
