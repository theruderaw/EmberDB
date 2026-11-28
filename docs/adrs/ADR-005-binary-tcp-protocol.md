# ADR-005: Versioned binary TCP protocol

- Status: Implemented (retrospective; historical approval and rationale not independently established)
- Recorded: 2026-11-29
- Decision owner: @theruderaw
- Implementation baseline: [`486ea08`](https://github.com/theruderaw/EmberDB/commit/486ea08a1102f4a6747906c7932d16e6cc659980)

## Context

Clients and the server exchange typed commands over TCP without HTTP semantics.

## Decision (as implemented)

Use a four-byte big-endian payload length and a 1 MiB payload limit. Protocol v2 encodes version and opcode/tag followed by binary arguments or response data; blobs have u32 lengths and integers are signed i64 big-endian. Error responses use tag 0xFF and u16 HTTP-inspired codes. Separate framing, codec and command execution. The CLI sends one request and waits for its response on a persistent connection. Reject oversized incoming frames with 413 and close; malformed payloads inside complete frames receive an error.

## Consequences and limitations

Binary values are supported by the wire codec; the CLI is a text interface. No multiplexing, canonical RequestIDs, authentication, encryption or unsolicited events are implemented. The protocol is not HTTP.

## Implementation evidence

- [`src/protocol.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/protocol.rs)
- [`src/codec.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/codec.rs)
- [`src/command.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/command.rs)
- [`src/version.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/version.rs)
- [`src/bin/ember-cli.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/src/bin/ember-cli.rs)
- [`tests/tcp_integration.rs`](https://github.com/theruderaw/EmberDB/blob/486ea08a1102f4a6747906c7932d16e6cc659980/tests/tcp_integration.rs)
