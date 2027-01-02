# Changelog

All notable changes to this project are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- The state machine runtime hooks report a leader stop and start when the term
  changes while the node remains leader between two status samples.
- `FollowerLease` applies the hold assumed across a restart before the first
  `reset`.
- The append reorder window's deadline follows the oldest message still held,
  so delivering earlier messages no longer expires newer ones early.
- A durable peer asked to take over before it has applied a committed membership
  change holds the request until it has, instead of dropping it.
- A durable peer leader that applies its own removal asks the most caught-up
  voter to campaign before stepping down, instead of leaving the group to wait
  for an election timeout.
- Durable-peer checkpoint and flushed-log recycling byte budgets accept every
  nonzero `u64` value. Budgets above 512 MiB no longer fail validation; journal
  capacity, segment geometry, and checkpoint payload limits remain unchanged.
- `RaftError::Busy` is a new variant for a request refused because a bounded
  resource is full or a leadership transfer is pending (read tokens, proposal or
  campaign receipts, the durable log cache, a pending transfer, the uncommitted
  byte budget). It is returned
  in place of `InvalidRequest` at those sites, so a host can retry it. Code that matches `RaftError` exhaustively needs an arm for
  it. See `docs/peer-runtime.md`, "Refusals that can be retried".

### Added

- `DurablePeer::replica_progress` reports each member's matched position, lag,
  send state and recent activity on the leader.
- `DurablePeer::failure` returns the first error that fenced a peer, and the
  "peer failed" error now names it.
- Linearizable follower reads via leader-confirmed ReadIndex forwarding
  (`MatrixRaftMultiRaftServer::forwarded_read_index_on_node` and
  `forwarded_read_index_for_group`). A follower read is forwarded to the group
  leader for a quorum-confirmed read index and served as safe only once the
  follower has applied up to that index. See
  [`docs/read_index_safety_review.md`](docs/read_index_safety_review.md).
- Continuous integration: formatting, warnings-as-errors build, tests, docs, an
  MSRV (Rust 1.82) job, a `cargo-deny` license/advisory gate, a blocking Clippy
  gate, and an informational coverage report (`cargo-llvm-cov`, ~85% overall).
- Error-path tests for forwarded reads (unknown group / node fail closed).
- Release automation: a tag-triggered crates.io publish workflow (with tag/version
  verification), a `CODEOWNERS` file, and documented panic/error-handling
  conventions (no `.unwrap()` in shipped library code).
- Open-source project files: `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`,
  `SECURITY.md`, issue and pull-request templates, and Dependabot configuration.
- Published-crate metadata: declared MSRV, documentation/homepage links, packaging
  `exclude`, and docs.rs configuration.

### Changed

- Read-index fanout tests assert the honest per-role safety contract — the
  quorum-confirmed leader certifies the read as safe while not-yet-applied
  followers report bounded-stale status — instead of requiring every node to be
  safe.
- Moved lint configuration (Clippy allows, rustdoc broken-link deny) to the
  Cargo.toml `[lints]` table so it applies package-wide.

### Fixed

- Applied rustfmt formatting and resolved all Clippy lints across the crate.
  Clippy now runs as a **blocking** CI gate (`cargo clippy --all-targets -- -D warnings`).

## [0.1.0]

- Initial MatrixRaft contract and readiness library extracted for TemporalStore:
  request/response types, storage and transport traits, read/write safety
  decisions, metric names, and fail-closed production-readiness reports.
