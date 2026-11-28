# Architecture decision records

Decision owner: @theruderaw.

Retrospective ADRs document the implementation at [main `486ea08`](https://github.com/theruderaw/EmberDB/commit/486ea08a1102f4a6747906c7932d16e6cc659980). They do not imply that historical alternative selection or approval was independently verified. Codex may independently create Proposed ADRs. Only @theruderaw may explicitly accept or reject them. Agents must not infer acceptance from implementation, passing tests, or CI, or accept an ADR on the owner's behalf. Preserve superseded records and reference their replacements. Keep ADRs focused on architectural decisions, with context, decision, consequences and evidence. Implementation, approval and verification are distinct.

| ADR | Decision | Status |
| --- | --- | --- |
| [ADR-001](adrs/ADR-001-binary-key-value-storage.md) | Binary key-value storage and synchronization | Implemented (retrospective) |
| [ADR-002](adrs/ADR-002-key-expiration.md) | Key expiration and TTL semantics | Implemented (retrospective) |
| [ADR-003](adrs/ADR-003-atomic-integer-counters.md) | Atomic integer counters over byte values | Implemented (retrospective) |
| [ADR-004](adrs/ADR-004-snapshot-persistence.md) | Versioned snapshot persistence | Implemented (retrospective) |
| [ADR-005](adrs/ADR-005-binary-tcp-protocol.md) | Versioned binary TCP protocol | Implemented (retrospective) |
| [ADR-006](adrs/ADR-006-bounded-server-lifecycle.md) | Bounded TCP connections and server shutdown | Implemented (retrospective) |
| [ADR-007](adrs/ADR-007-runtime-configuration.md) | File-based runtime configuration with environment overrides | Implemented (retrospective) |
| [ADR-008](adrs/ADR-008-isolated-integration-tests.md) | Isolated integration tests and CI | Implemented (retrospective) |

## Documentation structure

- [`adrs/`](adrs/): architecture decision records, including proposed and superseded records.
- [`decision-tracker/`](decision-tracker/README.md): open design questions, candidate directions and decision outcomes; this tracker does not grant architectural acceptance or implementation authorisation.

## Exclusions

The WAL development branch and future storage ownership, RequestID, scheduling and API architecture are not part of the verified main baseline. No new architectural proposal is accepted by these records. The root README describes an older milestone and is not authoritative for this baseline.
