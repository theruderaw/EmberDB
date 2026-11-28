# EmberDB agent guardrails

## Architecture decision records

- Codex may independently create and update **Proposed** ADRs in `docs/`, recording context, alternatives, the proposed decision, consequences, and test evidence.
- Only @theruderaw, the human decision owner, may explicitly accept or reject a proposal.
- Agents must not mark an ADR Accepted, infer acceptance from implementation or passing CI, or accept an ADR on the owner's behalf.
- Record explicit owner decisions and retain superseded or rejected records with their history.
- Keep proposals separate from accepted architecture. Escalate material architectural deviations before implementation.
