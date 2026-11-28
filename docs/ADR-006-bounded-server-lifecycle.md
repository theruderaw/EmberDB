# ADR-006: Bounded TCP connections and server shutdown

- Status: Implemented (retrospective; historical approval and rationale not independently established)
- Recorded: 2026-11-29
- Decision owner: @theruderaw
- Implementation baseline: [`486ea08`](https://github.com/theruderaw/EmberDB/commit/486ea08a1102f4a6747906c7932d16e6cc659980)

## Context

The server needs to limit concurrent client workers and avoid snapshotting while they mutate data.

## Decision (as implemented)

Use a nonblocking TCP listener and a blocking worker thread per admitted connection with configured socket read/write timeouts. An atomic connection limiter grants RAII permits and rejects excess clients with 503. Ctrl+C sets a shared shutdown flag; stop accepting, wait up to the configured shutdown timeout for permits to drain, then save the snapshot only if no clients remain.

## Consequences and limitations

The connection count is bounded, not total memory or execution time. Socket timeouts are not a whole-request deadline. An active worker can prevent snapshot saving by the shutdown deadline. No TLS or authentication is present; default bind is loopback.

## Implementation evidence

- [`src/connection.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/connection.rs)
- [`src/bin/ember-server.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/bin/ember-server.rs)
- [`src/config.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/config.rs)
- [`config.json`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/config.json)
- [`tests/shutdown_integration.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/shutdown_integration.rs)
