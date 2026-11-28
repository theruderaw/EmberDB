# ADR-004: Versioned snapshot persistence

- Status: Implemented (retrospective; historical approval and rationale not independently established)
- Recorded: 2026-11-29
- Decision owner: @theruderaw
- Implementation baseline: [`486ea08`](https://github.com/theruderaw/EmberDB/commit/486ea08a1102f4a6747906c7932d16e6cc659980)

## Context

The server can restore previously saved data on startup and persist data on a drained shutdown.

## Decision (as implemented)

Use JSON snapshot format v1 with binary key/value arrays and optional absolute Unix-millisecond expiry timestamps. Export live entries under a read lock. Restore validates version and duplicate keys, skips elapsed expirations, reconstructs monotonic deadlines and swaps the replacement map only after validation. Save using a temporary file in the destination directory, flush and sync the file, persist to the target, and sync the parent directory on Unix. Missing snapshots permit an empty start; invalid snapshots prevent startup.

## Consequences and limitations

Persistence is not per-write durable. The server saves on shutdown only when all connection permits are released; otherwise it skips saving. Crash or forced termination can lose changes since the previous snapshot. Wall-clock changes can affect restored TTL; Unix directory sync is explicitly platform-specific. WAL on another branch is outside this baseline.

## Implementation evidence

- [`src/persistence.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/persistence.rs)
- [`src/store.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/store.rs)
- [`src/version.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/version.rs)
- [`src/bin/ember-server.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/bin/ember-server.rs)
- [`tests/persistence_integration.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/persistence_integration.rs)
