# AGENTS.md — clustard handover notes

General-purpose clustering library: membership + rendezvous (HRW) placement
+ store-backed leases, extracted and generalized from `../rnkr-rs`
(`rnkr-cluster`, Stages 1–2), with a new generic **ask/tell** binary message
layer on top. `docs/DESIGN.md` is the canonical record of semantics — read
it before coding and treat it as the source of truth over your own
inference; `docs/REQUIREMENTS.md` holds the requirement ids (R-…). Parent
decision: `../rnkr-rs/docs/adr/0001-cluster-architecture.md` (Accepted,
Q1–Q5 resolved).

This file keeps **current state and constraints only**. Per-session history
goes to the git log.

## Status (as of 2026-12-29)

- Single crate `clustard` v0.6.0, edition 2024, **one directory per
  module** (`core/`, `topology/`, `mapping/`, `serialization/`,
  `transport/`, `routing/`, `api/`), public API re-exported at the crate
  root. Quality gates (`test`, `clippy --all-targets`, `fmt --check`,
  rustdoc `-D warnings`) green.
- DESIGN § 18: Stages 1–3 and 5 are implemented; **Stage 4 is partially
  implemented** — the exclusive-lease gate slice landed 2026-12-29
  (`Ownership::Exclusive` pre-activation gate + placement re-check, owner
  `MsgCtx.epoch` stamping, renewal on the dedicated `lease_renew` arm,
  loss/move-out halt with release; DESIGN § 10 `[verified 2026-12-29]`).
  Open: metrics/observability pass, rnkr-rs adoption spike.
- Coordination backends, each a type implementing both store traits:
  `StubStore` (single-node, epoch-1 grants), `MemoryStore` (feature
  `test-util`, shared in-process tables on the tokio clock),
  `PostgresStore` / `CassandraStore` / `RedisStore` (live DBs,
  server-side TTL + CAS/LWT), and `ReplicatedStore` (feature
  `replicated`, DESIGN § 21 — no external store: foca SWIM gossip,
  digest-pull anti-entropy, LWW lease replica; wire grammar in
  `serialization/replicated.rs`, machinery in `topology/replicated/`).
  The backend/feature is **`replicated`** — "gossip" is the mechanism
  word only (owner naming ruling 2026-12-26).
- Replicated seed model (R-SED-3, owner ruling **2026-12-28** supersedes
  the original stub-fallback draft): explicit `host:port` seeds,
  retry-forever join, exact self-filter (loopback is not a same-host
  token), and **no single-node mode switch** — an empty/self-only/un-
  resolvable answer set keeps re-resolving and the node stays
  discoverable by peers.
- Test suites: always-running `memory_store`, `replicated_store`,
  `fabric_memory`, `fabric_replicated`, `fabric_single_node`,
  `local_bypass`; env-gated live suites per DB backend (Conventions).
  The ask/tell fabric (DESIGN Layer 2) is verified by these suites — the
  old "proposed, unverified" caveat no longer applies to it. The § 10
  exclusive gate is verified by the registry unit tests plus the
  `exclusive_*` cases in `fabric_memory`, `local_bypass` and
  `fabric_postgres`.
- `benchmark` example: ping (named + ephemeral ask) and roundrobin (tell
  ring); default single stub node over the loopback carrier,
  `--backend memory|postgresql|cassandra|redis|replicated --nodes N` for
  an in-process cluster, `--name`/`--seed` for cross-process replicated
  swarms (`docs/QuickStart.md`).
- Publication files landed: `LICENSE` (canonical Apache-2.0 text — owner
  rulings: named `LICENSE`, never reflowed), `README.md`,
  `docs/QuickStart.md`, crates.io metadata. Full dependency tree scanned
  for Apache-2.0 compatibility; the only note is **foca 2.0 (MPL-2.0**,
  file-level copyleft), recorded in the README.
- Open questions: Q1–Q8 in REQUIREMENTS § 15 (fan-out mode, receiver
  forwarding, handshake strictness, non-member clients, TLS timing,
  ephemeral move-out ergonomics, actix vs hand-rolled actors, alternative
  carriers) plus Q9 items (b)–(e) (feature default, suspect-as-live, UDP
  carrier, advisory-Exclusive confirmation).

## Settled decisions — do not re-litigate

Inherited from rnkr-rs ADR-0001 (all owner-resolved there):

- Membership = **DB table + store-side TTL**, not gossip, not K8s-native.
  Liveness is time, not a version; all expiry math on the **store's
  clock** — node clocks never enter the protocol (the `replicated`
  backend is an opt-in deviation, DESIGN § 21.1; store backends stay
  the strict path).
- View identity = locally computed **content hash** of the sorted live
  rows; **no stored generation** (TTL expiry changes the set without
  writes).
- Identity tokens: **name** for placement (restart-stable, StatefulSet
  `POD_NAME`), **boot id** (minted per process start, never persisted,
  equality-only; **UUIDv7** since 2026-12-26 — the parent's v4 switched
  so § 21's greatest-boot tie-break is byte-comparable) for incarnation,
  **lease epoch** (i64, CAS-bumped only on holder change) as the only
  ordered token. Holder identity = the `(name, boot_id)` pair.
- Leases: **single-statement CAS acquire** (check-then-set races), batched
  renew (returned set = still held), release **expires and keeps the row**
  (epoch lineage stays monotonic; deletion would restart epochs at 1).
- Placement = **rendezvous/HRW** `argmax hash(member_name ‖ target)`; the
  hash is xxHash64 with an **explicit fixed seed** over length-prefixed
  fields, pinned by golden vectors — changing seed/framing is a
  coordinated-rollout event, never silent. clustard pins seed
  `0x434C5354` ("CLST").
- Coordination persistence = **two traits** (`MembershipStore`,
  `LeaseStore`), one implementation type per backend implementing both;
  single-node runs the same code path via a stub store (members = self,
  epoch-1 grants).
- Cluster mode implies a shared DB; a single replica may use the stub.
- Identity inputs stay **injectable** (node name via config/env — K8s
  supplies `POD_NAME` via the downward API; advertise address configurable).

New in clustard (owner brief 2026-12-21 + target-party/activation
clarifications 2026-12-22, mechanics in DESIGN.md):

- **The parties of messaging are target ids, not nodes**: messages flow
  `from`→`target` as arbitrary binary blobs (the sharding hash input);
  nodes are hosts and routers only. Ask/tell over a **framed binary TCP
  protocol**; ask's reply destination **is the sender's own target id**,
  routed by ordinary placement (HRW subset property covers reply routing
  under churn). A node may send only as a target its view places on it.
- **Ephemeral allocation**: apps explicitly request a target id guaranteed
  to hash to their node — pure placement computation (no store write; id
  embeds name+boot_id+nonce; RAII handle). Ephemeral ids are **never
  leased** (owner ruling 2026-12-22): a reconfiguration that moves one
  discards its return traffic — accepted limitation; AMQP/RabbitMQ-style
  durable replies are the recorded future remedy, explicitly not for the
  initial stages.
- **Activation**: a message for an owned, not-live target triggers the
  app's create-or-refuse callback (load-or-create state keyed by the
  target id — rnkr-rs: load the leaderboard, or create it) **before**
  acceptance; single-flight per target; Tell Ack only after activation;
  refusal = non-retryable `NotAccepted`.
- Live targets are **single-writer actors** (bounded mailbox per target) —
  the rnkr-rs single-owner-task invariant generalized; the virtual-actor
  model is adopted **without** an actix dependency (hand-rolled tokio
  tasks; Q7 records the choice).
- Delivery to **at least one node** (never Ok-and-lost); a non-owner
  receiver **may discard immediately** (reference behavior: NACK + hint);
  sender-side bounded retries with view refresh replace rnkr's hop-guarded
  HTTP proxy. At-least-once, dedup of ask responses by the requester; no
  ordering (per-target single writer is a concurrency property, not
  ordering); durability stays application-level.
- No serde in the crate (ADR-0003 spirit); no HTTP **in v1**; no rnkr-rs
  dependency; no actix dependency. The framed codec is carrier-agnostic:
  raw HTTP (not REST) and WebSocket carriers, and later mTLS over TCP or
  an HTTPS-based carrier, are recorded options the design must not
  preclude — not v1 scope (owner note 2026-12-22; R-TRN-6/7, Q8).
- `MsgCtx.epoch` carries the lease epoch for application-level fencing;
  with the `replicated` backend exclusivity is **advisory** (placement-
  gated grants, no fencing — § 21.1, pending Q9(e) confirmation).

## Milestones (execution stages, DESIGN § 18)

1. Coordination core port — **done**.
2. Fabric (proto, transport, client, factory/activation, loopback suites)
   — **done**.
3. Postgres + Cassandra stores (2026-12-24) and Redis store (2026-12-25)
   with live suites — **done**.
4. Exclusive-ownership lease policy (`MsgCtx.epoch`), hardening, rnkr-rs
   adoption spike — **pending**.
5. Replicated backend: foca SWIM + replicated lease table, feature
   `replicated`, always-running suites (2026-12-26) — **done**.

## Conventions (owner rules)

- **The agent never `git commit`/`git push`/`rm`** (`git rm` asks); leave
  work uncommitted and report it instead of retrying blocked commands.
- DESIGN.md is canonical; update it as semantics get verified and note
  deviations explicitly (mark what became `[verified]` and how).
- Dependency versions: resolve with `cargo add` (never hand-guess); hoist
  to `[workspace.dependencies]` if the crate grows into a workspace.
- SemVer on `[package].version`; **0.x unstable** (parent owner ruling
  2026-12-16): breaking changes to user-visible surfaces — the wire
  protocol, the hash seed/framing, public traits, config tunables — bump
  **MINOR**, not MAJOR. The agent performs bumps when its work changes
  user-visible behavior and reports old → new + justification; the owner
  commits.
- Rust edition 2024, stable toolchain.
- SQL statements live in the catalog `query/queries.toml` (sections
  `postgres.cluster`, `cassandra.cluster`), embedded with `include_str!`
  and rendered at connect; no statement literals in store code. The
  shared catalog mechanics (lookup, substitution, identifier validation)
  live in `topology/catalog.rs`.
- Binary codec is hand-rolled (DESIGN § 6); no serde, ever, in this crate.
- Randomness in tests/benches: `rand` dev-dependency with deterministic
  `SmallRng::seed_from_u64(seed)` + unbiased helpers
  (`SliceRandom::shuffle`, `RngExt::random_range`) — no hand-rolled PRNGs,
  no `%`-modulo (biased). CLI parsing in examples: `clap` (derive), not
  hand-rolled argv loops.
- Quality gates: `cargo test`, `cargo clippy --all-targets`,
  `cargo fmt --check`, `RUSTDOCFLAGS=-D warnings cargo doc`. Live suites
  env-gated: `CLUSTARD_POSTGRES_TEST=1` (port via env, default 15432),
  `CLUSTARD_CASSANDRA_TEST=1` (`CLUSTARD_CASSANDRA_HOST`/`_PORT`,
  default 127.0.0.1:9042), `CLUSTARD_REDIS_TEST=1`
  (`CLUSTARD_REDIS_HOST`/`_PORT`, default 127.0.0.1:6379, server needs
  `--databases 32`).
- Throwaway scripts/temp files go in `target/claude/workspace/<YYYYMMDD_hhmmss_iii>/`,
  not `/tmp`.
- Web search: built-in `websearch` tool (exa) first; fall back to the
  `brave` MCP tools only on failure (ask before switching for quality).

## Network & environment

- **Dev Postgres**: the rnkr-rs docker-compose instance — `postgres:19`
  (ADR-0008), host-mapped `127.0.0.1:15432`, db/user/pass `rnkr`, volume
  `rnkr-rs_rnkr-postgres`. Reuse it (fresh schema per test run; clustard
  auto-creates its own schema); don't assume the volume's rnkr board data
  — cluster data there is expendable (owner-confirmed 2026-12-16).
- **Dev Cassandra**: Apache Cassandra 5.0.9, workspace-local under
  `../rnkr-rs/target/claude/workspace/20261130_001500_000/` (own JDK 17,
  started via `run-cassandra.sh` there), listening on `127.0.0.1:9042`.
  Data expendable; live suites auto-create a fresh keyspace per test and
  drop it at the end.
- **Dev Valkey**: container `clustard-valkey` (`valkey/valkey:8.1`),
  `docker run -d --name clustard-valkey -p 127.0.0.1:6379:6379
  --restart unless-stopped valkey/valkey:8.1 --save '' --appendonly no
  --databases 32`. Data expendable; the numeric db *is* the keyspace —
  suites flush a fresh db per test (store 1–16, fabric 17–32, db 0 left
  untouched; the `benchmark` example occupies db 15).
- **framebox** (deployment target, GitOps via `../iac` — Argo CD
  auto-sync + prune + selfHeal, every change through a git commit): k3s
  single node; registry `framebox:5000` (plain HTTP); CloudNativePG
  operator 1.31.0, operand `ghcr.io/cloudnative-pg/postgresql:19.0-system-trixie`;
  CNPG `<cluster>-app` secret keys (`user`/`password`/`host`/`port`/
  `dbname`), services `<cluster>-rw|-r|-ro`; BestEffort pods forbidden on
  the node (explicit `resources.requests`).
- Node identity on k8s: StatefulSet `POD_NAME` via the downward API;
  advertise address = pod IP:port. Multi-process-on-one-host
  (`127.0.0.1:7901`, `:7902`, …) is a supported test scenario.
- Peer transport v1 is **plaintext TCP inside the trusted network**
  (pod-network posture; the edge owns TLS). When TLS lands: rustls with
  the explicit **ring** provider (parent ADR-0007; scheduled revisit
  February 2027). No plaintext fallback under `require` semantics
  (parent ADR-0006 convention).
- PostgreSQL **19** everywhere (compose/tests/CNPG operand).
- Dev-env MCP: codegraph (indexes rnkr-rs — useful when reading the port
  sources) and context7 (global).

## References

- Port sources (read-only): `../rnkr-rs/rnkr-cluster/src/`
  (`identity.rs`, `store.rs`, `stub.rs`, `view.rs`, `locator.rs`,
  `postgres_store.rs`), `../rnkr-rs/query/queries.toml`
  (`postgres.cluster` section), `../rnkr-rs/rnkr-frontend/src/proxy.rs`
  (the hop-guarded proxy this library's message layer replaces).
- `../rnkr-rs/docs/adr/0001-cluster-architecture.md` — parent ADR;
  `../rnkr-rs/DESIGN.md` § "rnkr-cluster — Cluster membership & leases" —
  the verified behavior being ported;
  `../rnkr-rs/docs/plans/2026-12-16-clustering-execution-plan.md` — the
  staged plan the parent followed (Stages 1–2 done there; Stage 3
  Cassandra became clustard's problem, DESIGN § 16).
- `docs/adr/0001-swim-engine-foca.md` — clustard's own first ADR
  (Accepted 2026-12-26): SWIM engine selection for the § 21 replicated
  backend. An unqualified "ADR-0001" elsewhere always means the **parent**
  rnkr-rs ADR; the local one is always "clustard ADR-0001".
- `../rnkr-rs/AGENTS.md` — the parent project's full handover (its
  leaderboard/engine/WAL content is deliberately absent here).
