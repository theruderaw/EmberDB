# ADR-007: File-based runtime configuration with environment overrides

- Status: Implemented (retrospective; historical approval and rationale not independently established)
- Recorded: 2026-11-29
- Decision owner: @theruderaw
- Implementation baseline: [`486ea08`](https://github.com/theruderaw/EmberDB/commit/486ea08a1102f4a6747906c7932d16e6cc659980)

## Context

The server and CLI load runtime settings rather than embedding all deployment choices.

## Decision (as implemented)

Load optional dotenv settings without overwriting existing environment variables. Read JSON from EMBERDB_CONFIG_PATH or config.json; override server address, max clients and timeout values using the supported environment variables. Validate positive limits/timeouts and nonempty bind and snapshot paths. Snapshot location is configured in JSON. The CLI uses the same configured address as its destination.

## Consequences and limitations

The configuration file is required; environment variables alone do not replace it. Bind and client destination are not separated. Snapshot path has no dedicated environment override at this baseline.

## Implementation evidence

- [`src/config.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/config.rs)
- [`config.json`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/config.json)
- [`src/bin/ember-cli.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/bin/ember-cli.rs)
- [`src/bin/ember-server.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/bin/ember-server.rs)
