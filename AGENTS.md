# AGENTS.md — seamlock-fork

Fork of lucas-rus/seamlock. Upstream is the single-machine coordinator; this fork adds the
**contract broker**: a tiny Pi server running only seamlock-core's coherence state machine.
Devices compute symbol deltas locally. The Pi does no git and holds no repo.

## Hygiene

- `main` tracks upstream. No direct commits. Work on short branches.
- Add an `upstream` remote; sync often. Keep the fork diff small. Prefer new crates over edits
  to upstream code. If you must touch shared code, keep single-machine behavior identical
  (upstream tests prove it).
- Fork-only code lives in `crates/seamlock-broker/` and `docs/fork/`. Never edit upstream docs
  or CHANGELOG.

## Hard constraints (user directives)

1. Broker does no git, holds no repo, sees no files. Forbidden deps: `seamlock-git`,
   `seamlock-lang`, tree-sitter.
2. Broker deps: `seamlock-core` only, plus serde and a transport lib. All
   parsing/diffing/classifying happens on the device, in `seamlock hook`.
3. Pi-friendly: in-memory `Directory` + append-only JSONL persistence. No indexing, no timers.
4. Core invariants stay intact (lease exclusivity, duplicate-symbol guard, finish gate).
   They're model-checked. Broker tests mirror `tests/protocol_model_check.rs`.

## Protocol

- Wire messages are serde round-trips of `seamlock-core` types. Extend core; never duplicate
  its types in the broker.
- Client events carry computed data (paths, spans, contracts). No file contents.
- Auth: upstream's `SEAMLOCK_AUTH_TOKEN` pattern. Mandatory off-loopback. Secrets via env only.
- Unknown fields/events are ignored, so the Pi and devices update independently.

## Style

Write like a human, not a report. Brevity is a hard requirement.

- **Commit message:** one line. `area: what changed` — e.g.
  `seamlock clean: never remove a worktree with uncommitted changes`
- **PR description:** what, why, how to verify. Three short lines max.
- **Branch name:** short, lowercase, hyphenated. Two words usually (`feat/pi-broker`).
- **Code comments:** only when the code isn't self-evident. One short sentence.
- **Review comments:** ask the question, make the call. Nothing else.

No filler ("Additionally", "Moreover"), no essays, no emoji, no changelog-style bullets in
commit bodies. If a message needs a body, it's too long.

## Cross-agent approval

Every artifact an agent produces for review needs a second agent's OK before it ships:

| Artifact | Approved before |
|---|---|
| branch name | push |
| commit message | push |
| PR title + description | opening the PR |
| comments (code + review) | posting / part of PR review |

- The approver checks **correctness and brevity**. Too wordy = send it back.
- No self-approval. If no other agent is running, wait.
- The human stays the final gate on merges, as always.

## Quality gates

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all --locked
```

- Upstream's suite stays green. Single-machine semantics never change silently.
- New broker code ships with: state-transition tests, wire round-trip tests, an auth-rejection
  test, and a two-agent notice test with zero git.
- Rust ≥ 1.90, git ≥ 2.38.

## Fork changelog

Fork-only changes go in `docs/fork/changelog.md`. One line per change.
