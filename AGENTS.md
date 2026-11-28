# EmberDB agent guardrails

Decision owner: @theruderaw. These rules apply to EmberDB, not other projects.

## Execution modes and authority

- Default to Guided — EmberDB unless the owner explicitly selects another mode. In Guided mode, the owner implements; provide one actionable step at a time, focused snippets, and full files only for new files or concepts. Wait for dependent results.
- Supervised — ChatGPT: implement only authorised scope, one approved action at a time. Escalate material decisions; do not seek redundant permission for authorised routine operations.
- Delegated — Codex: independently implement an established scope, with requirements, constraints, exclusions, acceptance tests, and commit/PR expectations.
- Agentic — ChatGPT Work: independently decompose and execute an authorised objective; stop at architectural conflicts, material deviations, or genuine blockers.
- Do not silently change modes or expand authorisation. Architecture exploration is not implementation permission. Preserve accepted decisions through handoffs.
- Only the owner can approve material design changes, merging, deployment, or destructive operations. Explicit authorisation may cover successive focused commits and pushes.

## Architecture decision records

- Maintain ADRs in `docs/adrs/` and consult `docs/README.md`. Maintain unresolved architectural decisions in `docs/decision-tracker/` in dependency order: record ID, question, alternatives, status, outcome and related ADR. Resolve or explicitly defer the current decision before progressing. The tracker does not grant acceptance or implementation authority. Consult the docs branch when the working branch lacks the records.
- Codex may independently create and update **Proposed** ADRs, documenting context, alternatives, decision, consequences, and evidence. Keep one focused architectural decision per record.
- Only @theruderaw may explicitly accept, reject, or approve superseding an ADR. Agents must not mark a proposal Accepted or Superseded on their own, or infer acceptance from implementation, CI, or a PR.
- Preserve rejected and superseded records and link replacements. Distinguish retrospective implementation evidence from historical approval.
- Escalate architecture changes before implementation. Do not bundle an unapproved architectural proposal with implementation that depends on it; keep proposal and implementation reviewable separately.
- Keep discussion on the highest-impact unresolved decision, one material decision at a time. Challenge guarantees and failure modes before requesting a decision.

## Branches, commits and pull requests

- Inspect the current branch, HEAD, working-tree status when local, and relevant remote state first. Preserve unrelated changes and local work.
- Use a purpose-named branch from the agreed base. Feature PRs target `main` unless explicitly instructed otherwise. Keep the docs branch for architectural records; do not import another project's staging or work-package conventions.
- Keep commits focused and logically separable. Use descriptive conventional-style subjects (e.g. `feat(wal): ...`, `fix(wal): ...`, `test(wal): ...`, `docs: ...`). Include related regression tests; separate audit/test-only commits and independent fixes where appropriate.
- Apply authorisation to commit, push, PR creation, merge, and deployment separately. Do not directly push to main or merge without explicit permission. Retain the owner's final review and merge responsibility.
- No force-push or history rewrite by default. A specific owner-authorised exception must preserve source contents and authorship, verify the old remote HEAD, and use an explicit force-with-lease rather than an unconditional force-push.
- Keep in-progress or acceptance-blocked PRs as drafts. Update the PR with scope, evidence, remaining findings, and actual CI results. Do not hide failures or bypass mandatory checks.

## AI commit attribution

Preserve the human as primary author. Apply attribution according to the mode that produced the change:

| Mode | AI secondary co-author |
| --- | --- |
| Guided — EmberDB | No |
| Supervised — ChatGPT | No |
| Delegated — Codex | Yes, for material contributions |
| Agentic — ChatGPT Work | Yes, for material contributions |

For applicable commits, append this exact trailer after a blank line:

```text
Co-authored-by: codex <codex@openai.com>
```

Include it for agent-authored implementation, documentation, tests, and formatting corrections within delegated or agentic work. Do not duplicate trailers, misattribute purely manual work, or rewrite existing history without specific approval. Preserve legitimate attribution in mixed-mode handoffs. Do not claim a Codex session executed a commit, or that GitHub renders a co-author avatar, unless verified.

## Verification and acceptance

- Inspect actual code, accepted decisions and tests before changing implementation. Prefer minimal coherent changes; avoid speculative abstractions and unrelated refactors.
- Document defects and guarantees using executable regression tests when possible. Retain failing acceptance tests until fixed; never suppress failures to obtain green CI.
- Before pushing Rust changes, run the applicable checks where execution is available:

```sh
cargo fmt --all
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

- If operating through the remote API without local Rust tools, disclose that limitation and verify the equivalent GitHub CI results or provide exact local commands. Never report an unexecuted test as passed.
- Batch authorised, separately scoped commits into one push when practical. Avoid duplicate full CI jobs for the same branch update; preserve the authoritative check and ordinary PR checks for other branches. Never treat a skipped check as a passing test.
- Cover success, errors, concurrency, resource lifecycle and failure recovery as relevant. Distinguish simulated faults and process-kill tests from physical power-loss verification. Preserve regression evidence and report exact revision and results.
- Review actual diffs and surrounding code. Distinguish blocking findings from non-blocking limitations; check that previously raised findings are resolved.

## Reporting and handoff

- Report commit and PR/diff links, exact local fetch/pull commands, current verification, unresolved decisions, limitations and independent implementation choices.
- Keep designed, implemented, tested, reviewed, committed, merged, deployed and operationally verified distinct. A push is not a runtime deployment.
- Do not claim completion if required acceptance criteria are unsatisfied. Never fabricate outcomes.
