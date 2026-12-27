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

## Status (as of 2026-12-27)

- Single crate `clustard` v0.5.0, edition 2024, **one directory per
  module** (`core/`, `topology/`, `mapping/`, `serialization/`,
  `transport/`, `routing/`, `api/`), public API re-exported at the crate
  root. Stages 1–2 (DESIGN § 18) are implemented and green (coordination
  core + ask/tell fabric; `benchmark` example runs ping/roundrobin, by
  default on one stub node over loopback, or as an in-process N-node
  cluster over loopback TCP via `--backend
  memory|postgresql|cassandra|redis|replicated --nodes N`). **Stage 3
  landed 2026-12-24** (committed):
  `PostgresStore` (feature `postgres`, default) implements
  both store traits from the `query/queries.toml` catalog; live backend
  suite `tests/postgres_store.rs` and three-node fabric suites
  `tests/fabric_postgres.rs` (live PG, real TCP) /
  `tests/fabric_single_node.rs` (stub + loopback) reproduce the example's
  ping (named + ephemeral) and roundrobin behaviors as assertions,
  env-gated `CLUSTARD_POSTGRES_TEST=1` (dev PG via env, default port
  15432). **`CassandraStore` landed the same day** (feature `cassandra`,
  default; DESIGN § 19): scylla driver, row TTL + LWT CAS + durable
  `lease_epoch` table, catalog section `cassandra.cluster`; live suites
  `tests/cassandra_store.rs` + `tests/fabric_cassandra.rs`, env-gated
  `CLUSTARD_CASSANDRA_TEST=1` (default `127.0.0.1:9042`). Backend
  catalog mechanics shared in `topology/catalog.rs`. **`MemoryStore`
  landed 2026-12-25** (feature `test-util`, now in `default`; DESIGN
  § 5): shared `Arc`-behind-Mutex tables on the **tokio clock**
  (`start_paused` tests drive expiry deterministically; tokio dev
  feature `test-util` enabled), per-handle advertise addresses via
  `with_address`; always-running suites `tests/memory_store.rs` (the
  Postgres store semantics ported, 11 tests) and
  `tests/fabric_memory.rs` (three memory-backed nodes over loopback TCP:
  ping/roundrobin ports **plus the churn cases** — crash reroute after
  membership TTL via a test-local `Crashable` store handle, and
  stale-view `Nack(NotOwner)` → view refresh → retry). **`RedisStore`
  landed 2026-12-25** (feature `redis`, default; DESIGN § 20): redis-rs
  (`ConnectionManager`), Lua CAS scripts + native `PX` expiry + `GETEX`
  renew, keyspace = the numeric db in the URL (no key prefix), catalog
  section `redis.cluster.statements`; live suites `tests/redis_store.rs`
  + `tests/fabric_redis.rs`, env-gated `CLUSTARD_REDIS_TEST=1` (default
  `127.0.0.1:6379`, dev container `clustard-valkey` with
  `--databases 32`).
  Quality gates (`test`, `clippy --all-targets`, `fmt --check`, rustdoc
  `-D warnings`, both with and without default features) pass.
- **2026-12-26: replicated-backend design landed (docs).** DESIGN § 21 +
  REQUIREMENTS (R-MEM-7..10, R-SED-1..5,
  R-LSE-7..8, R-TRN-8, R-TST-7, Q9) + this repo's own `docs/adr/` with
  **clustard ADR-0001** (`0001-swim-engine-foca.md`: foca 2.x as SWIM
  engine of an opt-in `ReplicatedStore`, feature `replicated`) —
  **Accepted by the owner 2026-12-26, committed**; same-day owner
  ruling narrowed the seed model (explicit `host:port` gossip
  addresses, retry-forever join, self-removal, pre-discovery-only Stub
  fallback, headless-Service compatibility verified — DESIGN § 21.5).
  Same-day **naming ruling**: the backend/feature is **`replicated`**,
  not "gossip" — "gossip" is the mechanism word only.
  Open Q9 items: feature default, suspect-as-live, UDP carrier,
  advisory-Exclusive confirmation. Unqualified "ADR-0001" elsewhere
  still means the **parent** rnkr-rs ADR; the local one is always
  "clustard ADR-0001".
- **`ReplicatedStore` landed 2026-12-26** (feature `replicated`,
  default; DESIGN § 21 now **[verified]**, uncommitted): foca 2.0 SWIM
  state machine owned by one swim task (timers → tokio time,
  `start_paused`-deterministic), hand-rolled foca `Codec` + lease-row/
  digest wire codecs in `serialization/replicated.rs` (no serde), a
  **second listener** on `gossip_addr` speaking § 6 frames + § 8 Hello
  to the reserved targets `b"\x00clustard:swim"` (Tell) and
  `\x00clustard:state` (digest Ask→Answer) — fabric rejects the
  reserved prefix; lease replica with placement-gated grants, LWW merge
  (epoch → tombstone → boot id) plus a per-row **seq issuance counter**
  that guards same-holder re-delivery (foca cached-broadcast
  re-forwarding would otherwise revive expired leases forever),
  tombstone collapse to a Gone epoch floor, xxHash64 seed `CLST+1`
  digest pull per random peer; seeds = explicit `host:port` with an
  injectable resolver, self-filter, empty/self-only ⇒ single-node,
  retry-forever join, re-discovery tick; graceful leave =
  drain-and-ack (250 ms flush window after foca `leave_cluster`,
  `leave()` awaits the ack, 2 s budget) — without the flush a process
  exit killed the Down broadcast mid-write (~16-ping stale views at
  peers). UUIDv7 boot ids (greatest-boot projection tie-break).
  Always-running suites `tests/replicated_store.rs` (14) +
  `tests/fabric_replicated.rs` (6, drop-in proof); `benchmark` gained
  `--backend replicated`, `--seed host:port` (repeatable), `--name`
  (cross-process runs; seeded nodes wait for join before pinging).
  Version bumped **0.4.0 → 0.5.0** (new public surface: config,
  feature, reserved target namespace; owner commits).
- **2026-12-27: publication files landed (uncommitted, owner
  commits).** `LICENSE` (canonical Apache-2.0 text from apache.org,
  byte-identical except the appendix placeholder → "Copyright 2026
  Nicola Orru" — user rulings: file named `LICENSE`, not `LICENSE.md`;
  text never reflowed); `README.md` (end-user: capabilities, limitations,
  docs map, dependency/feature table, provenance paragraph — mostly
  implemented with the locally hosted Qwen3.8 model + OpenCode, directed
  spec→design→implementation); `docs/QuickStart.md` (benchmark
  walkthrough: stub, in-process N-node backends, cross-process replicated
  swarm with `--name`/`--seed`/`--ephemeral`, roundrobin tell ring, source
  pointers to `examples/benchmark/{cluster,ping,roundrobin}.rs`);
  Cargo.toml crates.io metadata (`license = "Apache-2.0"`, description,
  repository, keywords, categories). Dependency license scan over the
  full normal+build tree (161 crates): all compatible with Apache-2.0
  distribution — notable: **foca 2.0 (MPL-2.0**, file-level copyleft,
  noted in README), xxhash-rust (BSL-1.0), Unicode-3.0 texts; no
  GPL/LGPL present.
- The design's two halves: Layer 1 (coordination core) is a **port** of
  verified rnkr-rs code (Stage 1–2, its tests green 2026-12-17); Layer 2
  (ask/tell fabric) is **proposed**, unverified until its tests exist —
  DESIGN.md marks every section `[verified-in-rnkr]` vs `[proposed]`.
- Open questions Q1–Q8 in REQUIREMENTS § 15 await owner answers
  (fan-out mode, receiver forwarding, handshake strictness, non-member
  clients, TLS timing, ephemeral move-out ergonomics, actix dependency
  vs hand-rolled actor model, alternative transport carriers — raw
  HTTP/WebSocket).

## Settled decisions — do not re-litigate

Inherited from rnkr-rs ADR-0001 (all owner-resolved there):

- Membership = **DB table + store-side TTL**, not gossip, not K8s-native.
  Liveness is time, not a version; all expiry math on the **store's
  clock** — node clocks never enter the protocol.
- View identity = locally computed **content hash** of the sorted live
  rows; **no stored generation** (TTL expiry changes the set without
  writes).
- Identity tokens: **name** for placement (restart-stable, StatefulSet
  `POD_NAME`), **boot id** (UUIDv4 per process start, never persisted,
  equality-only) for incarnation, **lease epoch** (i64, CAS-bumped only on
  holder change) as the only ordered token. Holder identity = the
  `(name, boot_id)` pair.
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

## Milestones (execution stages, DESIGN § 18)

1. Coordination core port: identity, target, view + golden vectors, store
   traits, stub + memory stores, poll loop, config.
2. Fabric: proto, transport, client ask/tell + ephemeral allocation,
   factory/activation + per-target dispatch; 3-node in-process
   integration suite on loopback TCP (MemoryStore).
3. Postgres store + SQL catalog, live suite against compose PG 19;
   Cassandra store (`cassandra.cluster` catalog), live suite against the
   dev Cassandra 5 (both landed 2026-12-24).
4. Exclusive-ownership lease policy (`MsgCtx.epoch`), hardening, rnkr-rs
   adoption spike.
5. Replicated backend: foca SWIM + replicated lease table, feature
   `replicated`, always-running suites (landed 2026-12-26).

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
  Cassandra becomes clustard's problem, DESIGN § 16).
- `docs/adr/0001-swim-engine-foca.md` — clustard's own first ADR
  (Accepted 2026-12-26): SWIM engine selection for the § 21 replicated
  backend.
- `../rnkr-rs/AGENTS.md` — the parent project's full handover (its
  leaderboard/engine/WAL content is deliberately absent here).
