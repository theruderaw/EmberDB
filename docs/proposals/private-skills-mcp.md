# EmberDB as a private-skills MCP portal

Date: 2026-12-01  
Status: Exploratory proposal; not an accepted ADR or implementation commitment.

## Motivation

AI clients can consume reusable skills from a public repository, while user-specific profiles, preferences, private skill content and workflow state should remain under the user's control. A self-hosted MCP (Model Context Protocol) portal backed by EmberDB could provide authenticated access to that state across supported AI clients without committing private information to a public repository.

Personalisation is a candidate first consumer. Its logical YAML profile can remain a portable representation, independent of the persistence mechanism.

## Candidate architecture

```text
AI client / skill
       |
       | MCP over authenticated HTTPS
       v
Self-hosted MCP portal
       |
       | EmberDB client / native protocol
       v
EmberDB (private network or loopback)
```

The portal is a separate application or adapter. EmberDB remains a general-purpose database with its own storage model and wire protocol. The portal owns the application-level profile schema, YAML serialization and MCP tool/resource contracts. Neither Aglets nor QNMP is a dependency.

## Candidate capabilities

- Retrieve authorised private skills, preferences and profile data.
- Validate and update selected profile fields and persistent workflow state.
- Import and export a portable YAML profile without exposing credentials.
- Prevent lost updates across concurrent clients through atomic conditional updates or an equivalent verified mechanism.

Initially the portal may serve a single owner. Multi-user isolation and arbitrary skill execution are outside the initial concept. Private skill content is data, not executable authority: tool permissions and explicit authorisation must remain independent of stored instructions.

## Deployment and security prerequisites

A future public domain may provide an HTTPS endpoint for remote MCP clients. A domain and TLS alone do not provide access control. The portal must authenticate clients using a mechanism supported by the intended MCP host, authorise every operation, validate inputs, restrict request sizes, protect secrets, and avoid logging private content. Public access to the native EmberDB TCP port is not required and must not be enabled for this use case.

Before storing authoritative personal state, verify persistence and crash recovery guarantees, backup/restore, concurrency semantics, and safe failure handling against the selected EmberDB version. These are prerequisites, not claims of existing support. Start with local-only validation and use non-sensitive fixtures until the security and durability requirements are satisfied.

## Open questions

- Which MCP clients and authentication flows need to be supported?
- Should YAML be stored as an opaque versioned document or mapped to individual keys?
- Which atomic update and durability guarantees are needed from EmberDB, and which belong in the portal?
- What are the minimal profile and private-skill resource/tool interfaces?

## Scope

This is a future application scenario for EmberDB, not a change to its core architecture, storage engine, protocol, or roadmap. No implementation, deployment, or architectural acceptance is implied. Resolve dependencies through the existing decision process before implementing the portal.
