# 1. SWIM membership engine for the replicated backend: foca

Date: 2026-12-26

## Status

Accepted (2026-12-26). The agent selected `foca` as the SWIM
implementation for the replicated backend per the owner's brief of the
same date ("Use the existing tell/ask/answer protocol as the transport …
investigate existing implementation of replicated, non-persistent,
caches and states on crates.io"; owner note same day: "the transport
requirement can be waived, it's not a hard requirement"). **Owner
accepted the same day** (commit of this file); the remaining open
questions below stay with the owner (REQUIREMENTS Q9).

Supersedes nothing. The parent decision
`../../../rnkr-rs/docs/adr/0001-cluster-architecture.md` (D1: DB-table
membership, gossip second-best) is **not** re-litigated: the store backends
stay the default and the strict path; this ADR governs only the engine of
the *additional opt-in* replicated backend (DESIGN § 21).

## Context

The replicated backend (DESIGN § 21, `[proposed]`) implements the existing
`MembershipStore` + `LeaseStore` trait pair over in-memory replicas that
converge by gossip instead of an external store. It needs a failure
detector + membership dissemination engine. Decision drivers:

- Crate conventions (AGENTS.md): hand-rolled binary codec, **no serde, ever,
  in this crate**; no actix; tokio; engine must not impose a runtime, a
  transport, or a serialization format.
- Owner preference (2026-12-26, waivable): gossip conversations ride the
  existing framed tell/ask/answer protocol on a separate port — rules out
  engines that hard-own their socket, favors a pure state machine.
- Deterministic tests on the tokio clock (the `MemoryStore` precedent,
  DESIGN § 5) — an engine with an internal wall clock would break the
  always-running suite posture.
- Kubernetes-friendly bootstrap: seed set from DNS or static list
  (DESIGN § 21.5); the engine itself must not care how peers are discovered.
- Repo posture is TCP-only so far (R-TRN-1); SWIM's UDP default is not a
  given here.

Crates.io survey of 2026-12-26 (API + docs.rs, versions/dates/licenses/deps
verified that day): membership/gossip crates found were `foca`, `chitchat`,
`swim` (+`swim-core`/`swim-db`), `swimmer`, `memberlist-types` (types crate
of an incomplete memberlist port), `saorsa-gossip-membership` (Saorsa/iroh
stack), pubsub gossip (`libp2p-gossipsub`, `iroh-gossip`), and state
libraries (`crdts`, `automerge`, `yrs`). Seed-discovery option: `kube`
5.3.0 (K8s API) — dropped with the owner's seed-model ruling of
2026-12-26 (explicit `host:port` seed list + headless-Service DNS
suffices; DESIGN § 21.5, R-SED-1..5).

## Considered options

### a. foca 2.0.0 (chosen)

SWIM + `SWIM+Inf.+Susp.` as a `no_std + alloc` state machine (MPL-2.0;
crates.io 2026-08-02; 1.0.0 2025-12-03 — stable line maintained ~monthly).
Repo `caio.co/de/foca` (issue tracker mirrored `github.com/caio/foca`).
Mandatory deps: `bytes`, `rand` only; `serde`/`postcard-codec`/`tracing` are
optional features and the default feature set is empty. Everything else is
injected: `Identity` (BYO identity type), `Codec` (BYO wire format for the
SWIM messages), `Runtime` (network, timers, notifications),
`BroadcastHandler` (custom payloads disseminated alongside membership),
plus `Foca::apply_many` for memberlist-style push-pull state sync on join.
No internal clock: time enters only through `Timer` events the host
schedules — deterministic by construction.

- **Pros**: rides any transport (the framed-codec-on-a-second-port design
  becomes a `Runtime` implementation, not a fork); hand-rolled `Codec`
  keeps serde out of the tree, honoring the crate convention; timer-driven
  state machine gives the deterministic `start_paused` suites for free;
  `BroadcastHandler` is exactly the seam the replicated lease table needs;
  `Identity` maps onto the `(name, boot_id)` pair natively; tiny dependency
  footprint; 1.x/2.x API stable; the crate's stated goals (small core, easy
  to test/simulate/reason about) match this project's culture.
- **Cons**: MPL-2.0 (copyleft file-level; fine as a dependency, noted for
  licensing hygiene); membership only — the lease-table replication layer
  (LWW entries, epoch floors, digest anti-entropy) is ours to build (true
  of every option except chitchat); single-maintainer bus factor; docs are
  the crate docs + SWIM paper, no operational battle stories published like
  chitchat's.

### b. chitchat 0.14.0

Gossip membership + Scuttlebutt (digest-based delta) reconciliation over a
versioned per-node key-value "cluster state" (MIT, quickwit-oss; crates.io
2026-11-05, releases 2026-08→11; used in Quickwit/Quickwit-family
deployments). `NodeState` offers `set`/`set_with_ttl`/`delete`/
`delete_after_ttl` with tombstones + GC — lease-shaped entries off the
shelf; phi-based adaptive failure detector; `live_nodes_watch_stream`;
dynamic seeds via a watch channel.

- **Pros**: the most complete off-the-shelf "replicated non-persistent
  state" found — membership *and* converging KV state including TTL keys;
  production-proven at scale (Quickwit); anti-entropy (digest delta) built
  in; dynamic seed updates built in; MIT.
- **Cons**: owns its transport (`spawn_chitchat` binds a UDP socket and
  runs its own server tasks — the waivable transport preference would be
  dead on arrival, and TCP/codec reuse impossible); `serde`, `zstd`,
  `tokio-stream`, `lru`, `itertools`, `anyhow` join the tree unconditionally;
  state model is `String → String` KV — the typed lease table
  (`(node_id, boot_id, epoch, ttl)`) and the epoch-floor lineage would live
  in string conventions, and the no-serde posture erodes;
  `Chitchat: !Sync` forces handle-mediated access; two membership sources
  (its `live_nodes()` vs the crate's `ClusterView` projection) unless
  carefully wrapped; `ChitchatId` generation is a monotonic counter, not
  the `(name, boot_id)` incarnation pair — restart semantics need remapping.

### c. swim 0.3.0 / swimmer 0.3.0

Rust SWIM implementations with their own UDP stacks. `swim` last released
2024-01-26 (~6.4k downloads; `swim-db` targets distributed-DB state);
`swimmer` dormant since 2021.

- **Pros**: purpose-built SWIM; `swim`'s crate family shows a layered
  design.
- **Cons**: low adoption and slow/no maintenance; own transport again;
  no broadcast/state dissemination matching the lease-table need; taking
  a dependency with these signals buys nothing over foca.

### d. libp2p-gossipsub / iroh-gossip (pubsub gossip)

- **Pros**: very active, large download counts; epidemic broadcast is a
  proven primitive.
- **Cons**: pubsub broadcast only — no membership, no failure detector, no
  state reconciliation; huge dependency trees (libp2p/iroh stacks). Wrong
  layer entirely.

### e. crdts 7.3.2 / automerge / yrs (state libraries)

- **Pros**: `crdts` gives vetted LWW-register/ORSWOT/MV datatypes;
  automerge/yrs are sophisticated converged documents.
- **Cons**: the lease table is not a textbook CRDT (expiry + fencing epochs
  + placement-gated grant need custom conflict rules anyway); `crdts` last
  released 2023-08; document CRDTs are serde-centric and far heavier than
  a `BTreeMap` replica with LWW merge; datatypes would still need a
  transport + digest protocol on top. Rejected for the backend; recorded as
  possible building blocks for *app-level* replicated state later.

### f. Hand-rolled SWIM

- **Pros**: zero dependencies; total control; consistent with this repo's
  hand-rolled codec/actors history.
- **Cons**: SWIM's value is the subtle timing/refutation/indirect-probe
  machinery; bugs are operational (false suspicion storms, split-brain
  flapping); foca provides that exact machinery as a testable state
  machine *without* imposing runtime/transport/serialization — the part
  worth hand-rolling here is the `Codec`, and foca leaves it pluggable.

## Decision

Use **foca 2.x** as the SWIM membership/failure-detection engine of the
replicated backend, wired as:

- `Identity`: `(node_id, boot_id)` with payload `{boot_id, fabric_addr,
  gossip_addr}` — a restart is a new identity (no incarnation-refutation
  ambiguity with the pre-restart process).
- `Codec`: **hand-rolled** binary codec for foca's `Message` enum — serde
  never enters the crate (convention upheld; foca's `postcard-codec`
  feature stays off).
- `Runtime`: the gossip task of the replicated backend; timers → tokio
  time (deterministic under `start_paused`); `send` → framed `Tell` to the
  reserved gossip target over the dedicated gossip listener's connection
  pool (DESIGN § 21.4).
- `BroadcastHandler`: the replicated lease-table entries (LWW), with
  digest-pull anti-entropy layered on top by clustard (foca reconciles
  membership, not arbitrary state).

Agent-selected 2026-12-26; **accepted by the owner the same day**.
Rejected as engine: chitchat (transport/socket ownership, dependency and
string-KV mismatch), swim/swimmer (maintenance), gossipsub/iroh (wrong
layer), crdts/document-CRDTs (wrong abstraction for lease semantics),
fully hand-rolled SWIM (foca removes only the risky, not the interesting,
part).

## Consequences

- New mandatory-in-feature dependency: `foca` (pulls `bytes`, `rand` into
  the normal tree — `rand` was dev-only until the 2026-12-26
  implementation). Feature `replicated`
  (ships default-on, like the other store backends; § 21.6).
  MPL-2.0 license enters the dependency set (file-level copyleft; no
  license obligations triggered for downstream users of clustard).
- The wire format of gossip is *ours* (our `Codec` inside our frames), so
  foca upgrades never change the clustard wire protocol; a foca `Message`
  grammar change is absorbed at our codec boundary.
- Semantics of the replicated backend deviate from R-MEM-1/2 (no store
  clock — SWIM + per-hop TTL decay instead) and soften R-LSE-1
  (placement-gated grant + LWW convergence instead of store CAS:
  double-grant window under view divergence). The deviations are itemized
  in DESIGN § 21.1; the store backends remain the strict path.
- Operational: a second listener port per node (`gossip_addr`); SWIM tunables
  (protocol period, indirect probes, suspicion timeout) join config.
- Implementation is DESIGN § 18 Stage 5; a 0.x MINOR bump accompanies it
  (new public surface: config, feature, reserved target-id namespace).

## Open questions

- ~~Ship feature `gossip` default-on…~~ **Settled by naming ruling
  2026-12-26 + implementation**: the feature ships as `replicated`
  ("gossip" is the mechanism word, not the name), default-on
  (consistency with postgres/cassandra/
  redis) — flip to default-off if the owner wants experimental gating.
- Projection liveness: `Alive ∪ Suspect` (design default, flap-averse;
  implemented this way) or
  `Alive` only (faster exclusion)?
- ~~A `kube`-based seed source…~~ **Resolved 2026-12-26**: the owner's
  seed model (explicit `host:port` gossip addresses, R-SED-1..3) plus
  verified headless-Service compatibility (R-SED-5, DESIGN § 21.5) make
  the kube-API source unnecessary; dropped.
- UDP as an alternate gossip carrier later (the `Runtime` seam keeps it
  open; the § 21.4 TCP decision is revisitable without touching the state
  plane).

## References

- DESIGN § 21 (replicated backend mechanics), § 18 Stage 5; REQUIREMENTS
  R-MEM-7..10, R-SED-1..5, R-LSE-7..8, R-TRN-8, R-TST-7, Q9.
- Parent ADR: `../../../rnkr-rs/docs/adr/0001-cluster-architecture.md`
  (D1 stays Accepted for the default posture).
- foca: <https://caio.co/de/foca>, <https://docs.rs/foca> (2.0.0,
  2026-08-02); SWIM paper (Das, Dimnagathan, Gardner, 2002).
- chitchat: <https://github.com/quickwit-oss/chitchat>,
  <https://docs.rs/chitchat> (0.14.0, 2026-11-05).
- Survey evidence: crates.io API queries 2026-12-26
  (`q=gossip`, `keyword=swim`, `keyword=membership`, `q=anti-entropy`,
  `q=replicated cache`, per-crate dependency endpoints).
