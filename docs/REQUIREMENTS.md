# clustard — Requirements

Status: draft for owner review (2026-12-21; revised 2026-12-22 with the
owner's target-party model, allocation and activation clarifications;
revised 2026-12-26 with the replicated-backend requirements — R-MEM-7..10,
R-SED-1..5, R-LSE-7..8, R-TRN-8, R-TST-7, Q9; DESIGN § 21, clustard
ADR-0001 **Accepted** 2026-12-26; same-day owner ruling narrowing the
seed model — R-SED-1..3; revised 2026-12-28 per owner ruling: no
single-node mode switch (R-SED-3) and a strictly exact self-filter so
multi-A seed answer sets are never over-filtered).
Sources: the initial constraints and the clustering layer of `../../rnkr-rs`
(`rnkr-cluster`, verified through Stage 2, 2026-12-17; parent decision
ADR-0001 there). Requirements marked **[inherited]** are carried over from
rnkr-rs as proven behavior to port; **[new]** are introduced by this project.

## 1. Purpose

A general-purpose clustering library providing:

1. The consistent-hashing placement and lease machinery from rnkr-rs,
   extracted and generalized (no leaderboard semantics).
2. A generic **ask/tell** message layer: any initialized client can send an
   arbitrary binary payload to an arbitrary binary **target id**, which the
   cluster routes to the node that consistently hashes to own it.

The **parties of messaging are target ids, not nodes**: messages flow
target→target (`from` → `target`); nodes only host and route. A receiving
host **activates** the target — creating or loading it through an
application callback — or drops the message (R-PLC-11).

The library must stay app-agnostic: no persistence of message payloads, no
domain types, no HTTP application surface (HTTP/WebSocket as *peer
transport carriers* is a separate, recorded option — R-TRN-6, Q8).
rnkr-rs is the reference adopter, not the design center.

## 2. Scope and non-goals (v1)

In scope: membership, placement, leases, binary peer transport, ask/tell
between target ids, ephemeral target allocation, target activation
(create-or-drop), per-target serialized dispatch, single-node degenerate
mode, Postgres, Cassandra and Redis coordination stores, in-memory test
store, and the opt-in replicated gossip backend (DESIGN § 21, feature
`replicated`, **[verified 2026-12-26]** — clustard ADR-0001).

Not goals in v1 (each gets re-evaluation, § 15 / § 16):

- No message durability or replay — delivery guarantees are network/routing
  level only; persisting accepted messages is the application's job (rnkr-rs
  does this with its WAL).
- No message ordering guarantees (per-target or otherwise). A live target
  still processes one message at a time — a concurrency property, not an
  ordering guarantee (R-MSG-11).
- No durable/replayable delivery: a rescheduled ephemeral target's return
  traffic is discarded (R-PLC-10, accepted limitation). Queue-based
  reliability (AMQP/RabbitMQ-style durable replies) is a recorded future
  direction, explicitly not for the initial stages.
- No TLS / authentication between peers (trusted-network assumption; the
  rnkr-rs pod-network posture). TLS/mTLS remains an option the design
  must not preclude (R-TRN-7, Q5).
- No gossip membership **by default** — the DB-table model is inherited
  (parent ADR-0001 D1) and stays the default, strict path. A gossip
  (SWIM/foca) **opt-in replicated backend** (feature `replicated`) is
  designed and implemented per DESIGN § 21
  and governed by clustard ADR-0001; R-MEM-7..10 and R-SED-1..5 apply
  only under it.
- No lightweight non-member clients (a client that talks to the cluster
  without being a member with a routable reply identity).
- No leader election, no distributed counters, no group membership beyond
  the member table.

## 3. Terminology

| Term | Meaning |
|---|---|
| node | A process running the library, identified by `(name, boot_id)` |
| boot id | UUIDv7 minted at process start, never persisted, equality-only (the parent's v4 switched 2026-12-26, DESIGN § 21.2) |
| target id | An arbitrary binary blob; the unit of placement and addressing |
| view | A node's snapshot of the live member set (polled, content-hashed) |
| owner | The member that `argmax` rendezvous-hashing picks for a target id |
| host | The target ids a node's current view places on it; delivery to an owned target dispatches to the application handler |
| from | The sending target id carried by every message; for ask it is the reply destination |
| live target | A target instance activated on its host node, with a bounded mailbox; processing is serialized per target |
| activation | Application callback invoked on the first message for an owned-but-not-live target: spawn (create/load) the target, or refuse — then the message is dropped |
| ephemeral target | A target id an app allocates on its hosting node, guaranteed by construction to hash there under the current view; never leased |
| lease | Store-enforced single-holder lock per target id with a monotonic epoch |
| tell | One-way message send (transport-confirmed, no application reply) |
| ask | Request between target ids; the sender's own target id is the reply destination, resolved by a routed answer message |

## 4. Identity — R-ID

- **R-ID-1 [inherited]** Every node has a stable **name** (placement input,
  restart-stable; on K8s the StatefulSet `POD_NAME`) and a **boot id**
  (UUIDv7 minted at process start, never persisted, compared for equality
  only; the parent's UUIDv4 switched with DESIGN § 21.2). Every process
  start is a new *incarnation*.
- **R-ID-2 [inherited]** Both identity inputs are injectable
  (config/env-supplied name, explicit boot id for tests/goldens).
- **R-ID-3 [new]** A client is "initialized" by starting (or attaching to)
  a node: initialization with a unique id + boot id grants cluster
  membership, target hosting, and the ability to send as hosted target ids.
  The **parties of messaging are target ids, not nodes** (owner
  clarification 2026-12-22): messages flow between target ids, nodes are
  their hosts and routers. In rnkr-rs terms the parties A and B are each a
  `[partition+leaderboard_id]` target.
- **R-ID-4 [new]** A node may originate messages **only from target ids its
  own view places on it** (targets it hosts). Every message carries that
  `from` target id; an ask's reply destination **is the sender's own target
  id**, routed by the same placement rules as any other message — which
  lands it on the node currently hosting the sender (R-PLC-5).

## 5. Membership — R-MEM

- **R-MEM-1 [inherited]** Membership is a store-backed table
  `(name, boot_id, address)`; each node heartbeats its own row every poll
  interval with a store-side TTL. Liveness is time, not a version.
- **R-MEM-2 [inherited]** All expiry math runs on the **store's clock**;
  node clocks never enter the protocol.
- **R-MEM-3 [inherited]** The member set can change without writes (TTL
  expiry). View identity is a locally computed content hash of the sorted
  live rows — no stored generation.
- **R-MEM-4 [inherited]** Each node polls members at a fixed interval and
  swaps its view on content-hash change. Two nodes that see the same live
  set always compute the same view identity.
- **R-MEM-5 [inherited]** Graceful leave deletes the node's own row
  (boot-id-guarded); crash departure is TTL expiry.
- **R-MEM-6 [new]** On view change the node maintains its peer
  connections: dial members as needed (lazily), drop connections to
  departed members.

Replicated backend only (DESIGN § 21, feature `replicated`,
**[verified 2026-12-26]**;
these are deliberate deviations from R-MEM-1/2/5, not restatements):

- **R-MEM-7 [new]** Liveness comes from a **SWIM failure detector**
  (foca, clustard ADR-0001): probes, indirect probes, suspicion — no
  store-side TTL and no store clock (deviation from R-MEM-1/2, accepted
  with the backend). A member is live while SWIM says `Alive` **or**
  `Suspect` (suspects are refutable; treating them dead on sight would
  forfeit indirect probing).
- **R-MEM-8 [new]** The SWIM membership **projection** preserves the
  strict-path view machinery: projected rows are sorted and fed to the
  same content-hash `ClusterView`, so R-MEM-3/4 and all placement
  properties hold over the projected set; the poll loop is unchanged.
- **R-MEM-9 [new]** SWIM identity is the incarnation pair
  `(name, boot_id)`: a restart is a **new identity** (no incarnation
  counter is asked to order two processes sharing only a name); the old
  identity dies by the failure detector. The projection keeps one row
  per name; during a restart overlap the more recently joined identity
  wins (transient, bounded by the SWIM window).
- **R-MEM-10 [new]** Graceful leave is a SWIM Down broadcast plus lease
  tombstones (§ 21.2/§ 21.3); crash departure is detector-confirmed
  death in O(log N) rounds.

Seeds and bootstrap (replicated backend only; owner ruling 2026-12-26
narrowing the first draft):

- **R-SED-1 [new]** Seeds are an explicit list of **`host:port`
  addresses of the dedicated gossip listener** (R-TRN-8). `host` is a
  DNS name or an IPv4 address; IPv6 literals in the bracketed
  `[addr]:port` form are supported. One resolver path
  (`std::net::ToSocketAddrs` on `spawn_blocking`, no new dependency)
  covers all forms and both address families; a hostname's whole answer
  set becomes seed candidates. Example CLIs expose
  `--seed host:port` (repeatable) and CSV `--seeds host:port,host:port`
  (clap). No other seed source (the draft's `kube`-API option is
  dropped — R-SED-5 makes headless DNS sufficient in-cluster).
- **R-SED-2 [new]** Seeds are **onboarding-only**: first connection
  after start, and re-connect after full isolation. While joining,
  unreachable seeds are **retried forever** (re-resolving each attempt).
  Once joined, seed discovery is **suspended**; it **resumes** only when
  the node loses connectivity to every other member (projection shrinks
  to self-only). Steady-state connectivity is SWIM's job, not the seed
  list's.
- **R-SED-3 [new]** A node may list **itself** as a seed: entries that
  resolve to the node's own gossip address are dropped each round and
  the all-self case is **logged**. The filter is exact IP:port equality
  plus a same-port match only when either side is the unspecified
  address; loopback is not a same-host token, so a loopback bind never
  swallows a peer's A record from a multi-address answer
  (owner ruling 2026-12-28). There is **no single-node mode switch**
  (supersedes the 2026-12-26 "stub fallback decided once at startup"
  wording): an empty, self-only or unresolvable answer set keeps the
  join loop re-resolving forever — the seed A records may not exist
  yet — and the gossip listener stays open so peers can onboard this
  node at any time. While alone, the projection is self-only with
  epoch-1 grants (the R-SNG-1 *behavior*, not a mode). The node never
  swaps lease semantics mid-session: a gossip singleton with infinite
  retry is the only posture, from startup through isolation.
- **R-SED-4 [new]** A joiner converges to the cluster's full lease
  table via the § 21.3 digest pull (catch-up), not only incremental
  broadcasts: after SWIM join, an anti-entropy round with any live peer
  transfers the entries the joiner lacks.
- **R-SED-5 [new]** The seed model is **headless-Service compatible**
  (k8s docs verified 2026-12-26, DESIGN § 21.5): a lookup of
  `<svc>.<ns>.svc.cluster.local` returns **all** selected pods' IPs
  (consumed as a set / round-robin — joining through any one candidate
  is enough); records gate on pod readiness unless
  `publishNotReadyAddresses: true` (recommended for the gossip
  service); the node identifies **self** by exact IP:port equality
  against its own gossip advertise address (`status.podIP` downward API
  + gossip port), so self appearing in the answer set is filtered per
  R-SED-3 with no name parsing.

## 6. Placement — R-PLC

- **R-PLC-1 [new, generalizing inherited]** Placement is rendezvous
  (HRW) hashing: `owner(target) = argmax over live members of
  hash(member_name ‖ target_bytes)`. The target id is an **arbitrary binary
  blob** (rnkr-rs's `(partition, leaderboard_id)` becomes one such blob).
- **R-PLC-2 [inherited]** The hash is xxHash64 with an **explicit fixed
  seed** over length-prefixed fields — never `std` `DefaultHasher`. Seed
  and framing are pinned by golden vectors; changing them reshuffles every
  assignment at once and is a coordinated-rollout event, never silent.
- **R-PLC-3 [inherited]** Scale N→N+1 moves ~1/(N+1) of targets; only the
  members present in a node's view compete.
- **R-PLC-4 [new]** Placement is a pure function of `(view, target)`:
  deterministic on every node that sees the same live set; no store access,
  no state.
- **R-PLC-5 [new]** A node's **hosted set** is exactly the target ids its
  current view places on it; there is no separate target registration (v1).
- **R-PLC-6 [new]** Delivery of an owned target's message goes through
  activation (R-PLC-11/12) into a per-target handler instance; the app
  decides create-or-refuse for any target bytes it sees.
- **R-PLC-7 [new]** **Allocation:** an app can ask the node for an
  ephemeral target id guaranteed to hash to that node under its current
  view — a reply identity for client code with no domain target (owner
  clarification 2026-12-22: explicit, **application-requested**
  allocation, not an implicit per-node key). Allocation is pure placement
  computation: no store write, no coordination message.
- **R-PLC-8 [new]** Ephemeral ids embed node name + boot id + nonce: a
  restart invalidates the previous incarnation's ids (stale traffic dies
  quietly); the handle is RAII (drop unregisters); allocation is bounded
  (probe cap, registry capacity § 12).
- **R-PLC-9 [new]** Guarantee: an allocated id stays hosted by its
  allocating node under every later view that is a subset of the
  allocating view (HRW monotonicity). Membership *addition* can move it —
  inherent to HRW, not an implementation gap.
- **R-PLC-10 [new]** Ephemeral targets are **never written to the lease
  table** (owner ruling 2026-12-22): they coordinate nothing. If a
  cluster reconfiguration reschedules one away from its node, inbound and
  return messages to it are discarded and in-flight asks time out — an
  **accepted reliability limitation**; durable reply delivery
  (AMQP/RabbitMQ-style, § 2) is the recorded future remedy. The app's
  recovery is to re-allocate.
- **R-PLC-11 [new]** **Activation:** when a node receives a message for a
  target its view places on it that is not live locally, the library
  invokes the application's activation callback before accepting. The app
  spawns the target — create or load state keyed by the target id
  (rnkr-rs: load the leaderboard named by the target id, or create a new
  empty one) — or refuses it.
- **R-PLC-12 [new]** Activation is **single-flight per target**
  (concurrent messages queue into the target's bounded mailbox until it
  resolves). Acceptance — and a Tell's Ack — fires only after activation
  succeeded: success is never reported for a target the app refuses
  (R-MSG-4). Refusal or activation timeout drops the message with a
  non-retryable error to the sender (reference behavior: Nack
  `NotAccepted`).

## 7. Leases — R-LSE

- **R-LSE-1 [inherited, generalizing]** A lease store keyed by arbitrary
  target id provides at most one holder per target, enforced by a
  **single conditional store write** (CAS), not by node cooperation.
- **R-LSE-2 [inherited]** Holder identity is the incarnation pair
  `(name, boot_id)`; re-acquisition after a restart of the same name is a
  holder change and bumps the epoch.
- **R-LSE-3 [inherited]** Every grant returns the monotonic per-target
  **epoch** (i64). Epochs bump only on holder change; a self-renewal keeps
  the epoch. Consumers stamp their own durable records with
  `(holder, epoch)` to make stalled former holders' writes detectable.
- **R-LSE-4 [inherited]** Renewal is batchable: renew a set of targets,
  learn the subset still held; lost targets must halt writes until
  re-acquired.
- **R-LSE-5 [inherited]** Release **expires** the row and keeps it (never
  deletes): the epoch lineage stays monotonic.
- **R-LSE-6 [new]** Leases are **optional to the message layer**. A node
  may accept messages for every target its view places on it (at-least-once
  semantics), or enforce exclusive acceptance behind a held lease
  (single-owner semantics, write-halt on loss). The policy is per handler,
  default view-only.

Replicated backend only (DESIGN § 21, **[verified 2026-12-26]**;
deviations from
R-LSE-1/5, accepted with the backend):

- **R-LSE-7 [new]** Grant is **placement-gated, not CAS**: only the node
  the local view places as `owner(target)` writes the target's entry
  (non-owners get `Ok(None)`, the same visible outcome a contended store
  CAS gives the loser). Holders converge by LWW gossip; single writer is
  guaranteed **eventually** — while views diverge there is a double-grant
  window and `Ownership::Exclusive` is **advisory**. Strict fencing
  requires a store backend.
- **R-LSE-8 [new]** Epoch lineage (R-LSE-3) survives rolling restarts
  via a gossiped per-target **epoch floor** (max epoch ever seen; holder
  change ⇒ floor + 1, self-renewal keeps the epoch; every merge keeps
  the max). It does **not** survive a full-cluster outage — lineage
  restarts at 1 there, the explicit cost of non-persistence. Lease TTLs
  travel as **remaining time** (no absolute node timestamps on the wire;
  per-hop decay), and renew doubles as re-broadcast (R-LSE-4's
  still-held set drives the same halt path as the store backends).

## 8. Messaging — R-MSG

- **R-MSG-1 [new]** Messages carry an **arbitrary binary payload** (byte
  blob, no schema; size-capped by config § 12) to an arbitrary binary
  **target id**, plus the sending target id (`from`, R-ID-4).
- **R-MSG-2 [new]** **Tell** is a one-way send: no application answer.
  (The sender may still observe a transport-level confirmation; that is an
  implementation detail, not an application reply.)
- **R-MSG-3 [new]** **Ask** requires an answer message. The request
  carries the sender's own target id (`from`) and the cluster routes the
  answer back to it by the same placement rules as any other message —
  to the node currently hosting the sender's target (R-ID-4, R-PLC-5).
- **R-MSG-4 [new]** **Delivery guarantee:** the cluster guarantees
  delivery of each message to **at least one node**. Precisely: a send is
  reported successful only once a node that considers itself the owner of
  the target has accepted it; if delivery is not achieved within a bounded
  retry budget (with view refreshes between attempts), the send fails with
  an explicit error and the caller decides further action. Silent loss
  reported as success is forbidden.
- **R-MSG-5 [new]** **Discard rule:** a receiving node that receives a
  target id its own view does not place on it is **allowed to discard the
  message immediately**. The reference behavior answers the sender's
  connection with a placement NACK (plus an owner hint) so R-MSG-4's retry
  loop converges faster; discarding without a NACK must remain legal (and
  is the required behavior for frames that are malformed, oversized, of an
  unknown version, or addressed to a handler with no capacity).
- **R-MSG-6 [new]** Duplicates: retries make delivery at-least-once.
  Ask answers are correlated by `(from target, message id)` and
  deduplicated by the requester (exactly one visible to the caller). Tell duplicates reach the application unless
  it deduplicates; payloads must be idempotent-retryable or carry the
  message id (which the library surfaces to the handler).
- **R-MSG-7 [new]** Ask has a caller-visible timeout; exhaustion surfaces
  as a timeout error. A late answer (after the caller gave up) is
  discarded by the requester.
- **R-MSG-8 [new]** Backpressure: handler dispatch uses bounded inboxes;
  an overflowing handler yields a NACK (busy) so the send retries
  elsewhere/later rather than growing unbounded buffers.
- **R-MSG-9 [new]** Applications implement a **factory** (the activation
  callback) plus per-target handler instances with `tell` and `ask` entry
  points; each message reaches its target's instance with the delivery
  context (from target, message id, lease epoch when held).
- **R-MSG-10 [new]** Ordering is not guaranteed on any axis. Payload
  integrity is per-frame (framed transport detects corruption; no
  application-level checksums in v1).
- **R-MSG-11 [new]** **Per-target single writer:** a live target processes
  one message at a time (bounded mailbox, FIFO from enqueue onward). This
  is the invariant rnkr-rs relies on for command application; it is
  **not** an ordering guarantee across the network (R-MSG-10 still holds).

## 9. Transport — R-TRN

- **R-TRN-1 [new]** Peer transport is a **framed binary protocol over
  TCP** (v1's only carrier): length-prefixed frames, a fixed header
  (magic, version, type, message id), hand-rolled codec, no serde, no
  HTTP **in v1** — the codec itself stays carrier-agnostic so a raw-HTTP
  or WebSocket carrier can be added later without touching frame
  semantics (R-TRN-6; owner note 2026-12-22, open question Q8).
- **R-TRN-2 [new]** One persistent connection per peer pair, dialed
  lazily, reconnected with backoff, closed when the peer leaves the view.
- **R-TRN-3 [new]** A connection handshake identifies the peer
  `(name, boot_id)`; mismatch against the node's view is logged (strict
  rejection is a config option).
- **R-TRN-4 [new]** Every frame carries a protocol version; unknown
  versions are rejected at the frame level, never misinterpreted.
- **R-TRN-5 [new]** Hard caps: target id, payload, and total frame size
  (config § 12); oversized frames are rejected without partial delivery.
- **R-TRN-6 [new]** The framed codec is defined over an **abstract duplex
  byte stream**; connection establishment (dial/accept) is kept separate
  from frame semantics so alternative carriers remain open later: **raw
  HTTP** (one frame exchange per request/response, not REST) and
  **WebSocket** binary-frame tunneling (owner note 2026-12-22). Carrier
  metadata (e.g. custom HTTP headers) carries out-of-band information —
  authentication, tracing — only: it is never an input to placement,
  delivery identity, or the wire frame itself.
- **R-TRN-7 [new]** The design must not preclude **TLS or mTLS** over the
  raw-TCP transport or an HTTPS-based carrier (not to be implemented in
  v1). Securing the stream happens before the `Hello` handshake, which
  stays the authoritative peer identification: a client certificate that
  names the node may later be cross-checked against the membership row,
  never substituted for the handshake.
- **R-TRN-8 [new, replicated backend — DESIGN § 21.4, [verified]]** The
  gossip plane is a **second TCP listener** (`gossip_addr`) speaking the
  same frame grammar, `Hello` handshake and caps: ordinary frames to
  **reserved system targets** (`b"\x00clustard:swim"`,
  `b"\x00clustard:state"`), served by the gossip service's own accept
  loop — gossip reaches arbitrary members by design, so these ids never
  enter the ownership check or activation path; the **fabric** router
  rejects the reserved prefix (`Nack(Unsupported)`). The
  `b"\x00clustard:"` target-id prefix is
  reserved from applications. Separate listener ⇒ separate
  firewall/NetworkPolicy surface and no head-of-line blocking against
  application payloads; the owner's transport preference (reuse
  tell/ask/answer) is waivable, and a UDP carrier stays open at the
  `Runtime` seam (clustard ADR-0001).

## 10. Single-node mode — R-SNG

- **R-SNG-1 [inherited]** A stub coordination store (members = self, every
  lease granted at epoch 1) lets single-node and clustered deployments run
  **one code path**: HRW over the one-member view is always self, every
  message is local.
- **R-SNG-2 [new]** With the stub store the node must not open any TCP
  listener dependency for correct operation (loopback dispatch may still
  use the framed path; no behavior change required).

## 11. Operations — R-OPS

- **R-OPS-1 [new]** All lifecycle steps are observable via `tracing`:
  view changes (member count, content hash), sends/nacks/retries, ask
  timeouts, handler backlog, lease acquire/loss.
- **R-OPS-2 [new]** Graceful shutdown: stop accepting, drain or NACK
  in-flight, leave the member table, release all leases, close peers.
- **R-OPS-3 [inherited]** Store outage freezes topology updates and lease
  operations; the node keeps its last view and keeps serving per policy
  (same posture as rnkr-rs). A store outage is already a persistence
  outage for apps that co-locate their data.

## 12. Configuration — R-CFG

- **R-CFG-1 [inherited/new]** Tunables with defaults, plain Rust config
  struct (no config format imposed):

| Tunable | Default |
|---|---|
| poll interval | 1 s |
| membership TTL | 3 s |
| lease TTL | 15 s |
| lease renew interval | 5 s |
| connect timeout | 5 s |
| ask timeout | 10 s (per-call override) |
| send attempts | 3 (1 + 2 retries) |
| retry view-refresh backoff | 100 ms |
| per-target mailbox capacity | 1024 |
| max concurrent activations | 64 |
| activation timeout | 10 s |
| max live targets | 0 (= unlimited) |
| peer write-queue frames | 256 |
| ephemeral registry capacity | 65 536 |
| alloc probe cap | 10 000 |
| max target size | 1 KiB |
| max payload size | 1 MiB |
| max frame size | 4 MiB |

Replicated backend additions (DESIGN § 21.6, **[verified 2026-12-26]**;
validation: suspicion timeout ≥ 2 × `swim_interval`, `gossip_addr` ≠ the
fabric advertise address):

| Tunable | Default |
|---|---|
| gossip addr | required with `ReplicatedStore` (`:0` resolves like the fabric listener) |
| `swim_interval` | 1 s |
| `swim_indirect_probes` | 3 |
| `swim_suspicion_timeout` | 4 s (= membership TTL) |
| `anti_entropy_interval` | 1 s |
| seeds | list of `host:port` gossip addresses; whole multi-A answer sets are candidates; empty/self-only ⇒ keep polling, stays discoverable — no single-node switch (R-SED-3) |
| seed retry backoff | initial 500 ms, cap 30 s; retried forever while joining / re-joining |

No `lease re-broadcast` tunable (local writes broadcast immediately;
periodic spread is the anti-entropy round) and no gossip connect timeout
(refusals surface immediately; the backoff covers retries).

## 13. Quality gates — R-TST

- **R-TST-1 [inherited]** Golden-vector tests pin the hash seed, field
  framing, placement scores and view content hash.
- **R-TST-2 [new]** Codec round-trip and truncation/corruption tests;
  frame-cap enforcement tests.
- **R-TST-3 [new]** Multi-node in-process integration tests (≥ 3 nodes,
  shared in-memory store, real TCP on ephemeral loopback ports) cover:
  routing to owner, the discard rule, ask round-trip via the sender's
  target id, ephemeral-allocated ask round-trip, activation create/drop
  and single-flight, NACK →
  view-refresh → retry success, node-death reroute within ~membership
  TTL, busy-handler backpressure, answer dedup.
  *Status 2026-12-25:* covered by `tests/fabric_memory.rs` (always
  running, shared `MemoryStore`) and the Postgres/Cassandra fabric
  suites — routing to owner, ask round-trip via the sender's target id,
  ephemeral-allocated ask round-trip, **NACK → view-refresh → retry**
  (`stale_view_nack_then_retry`) and **node-death reroute within the
  membership TTL** (`crashed_node_reroutes_after_ttl`). Still untested:
  the discard rule, activation create/drop and single-flight,
  busy-handler backpressure, answer dedup.
- **R-TST-4 [inherited]** Live-gated suites (`CLUSTARD_POSTGRES_TEST=1`
  against PostgreSQL 19, `CLUSTARD_CASSANDRA_TEST=1` against Cassandra
  5) verify the store (CAS semantics, TTL expiry, epoch monotonicity,
  incarnation takeover) and a 3-node e2e.
- **R-TST-5 [new]** Unit tests pin the HRW subset property (a target owned
  by X under view V stays owned by X under every subset view containing
  X) — it is the basis of reply routing to the sender's target id under
  churn.
- **R-TST-6 [inherited]** `cargo test --workspace`, `cargo clippy
  --workspace --all-targets`, `cargo fmt --check`, rustdoc with
  `-D warnings`.
- **R-TST-7 [new, replicated backend — DESIGN § 21.8, [verified]]**
  **Always-running** suites (no external service exists to gate on):
  store-level convergence on the paused tokio clock (join, crash →
  dead after the SWIM window, graceful leave, lease round-trips, epoch
  floors, gossip-retransmission anti-revival, late-joiner digest
  catch-up),
  plus the standard three-node fabric scenarios re-pointed at
  `ReplicatedStore` as the drop-in proof. Partition-with-heal LWW merge
  shipped as the crash/leave reroute cases (DESIGN § 21.8). The DNS
  seed path is an
  injectable resolver seam; live DNS is not a test subject.

## 14. Compatibility — R-CMP

- **R-CMP-1 [new]** clustard depends on nothing from rnkr-rs. The future
  adoption direction is rnkr-rs (its `rnkr-cluster`) depending on clustard.
- **R-CMP-2 [new]** The wire protocol, the hash seed/framing, the public
  trait shapes, and the tunables are user-visible surfaces: breaking them
  follows the parent project's SemVer policy (0.x unstable: breaking
  changes bump MINOR).
- **R-CMP-3 [new]** Adopting clustard changes rnkr-rs placements once
  (clustard pins its own hash seed and byte-level target framing; see
  DESIGN.md § 16). This is an accepted one-time reshuffle at adoption
  time, executed as a coordinated rollout.

## 15. Open questions (for the owner)

Owner calls still pending. Resolved questions moved to § 16.

- **Q1** Fan-out mode for tells (send to *all* live members, receivers
  apply the discard rule): useful addition for extreme-divergence
  tolerance, or keep the single-owner send + NACK retry as the only v1
  path? (v1 design: retry only.)
- **Q2** Receiver-side forwarding (a non-owner forwards once, hop-guarded)
  vs the design's pure sender-side retry:
  forwarding hides latency from clients but complicates the semantics.
  (v1 design: no forwarding.)
- **Q3** Handshake strictness default (log vs reject on boot-id
  mismatch). `Config::handshake_policy` ships both options; the default
  is `LogAndServe`.
- **Q6** Ephemeral move-out ergonomics: signal + app re-allocates (design
  default), or library-side auto re-allocation/indirection?
- **Q7** The target/activation/mailbox seam is a virtual-actor model
  (Akka Cluster Sharding lineage). Depend on `actix`/`actix-rt`, or keep
  hand-rolled per-target tokio tasks and adopt only the model (design
  default — runtime control, wire-codec control and the no-serde
  constraint are the reasons; DESIGN § 9.1)?
- **Q8** Alternative transport carriers: keep
  framed TCP as v1's only carrier behind the carrier-agnostic codec
  (R-TRN-6, design default), and schedule **raw HTTP** (one frame
  exchange per request/response, not REST) and/or **WebSocket**
  tunneling later for the custom-header niceties (out-of-band
  communication, authentication)? If adopted, which header scheme binds
  to node identity, and does mTLS ride in via the HTTPS carrier or the
  raw-TCP TLS variant (Q5, R-TRN-7)?
- **Q9** Replicated backend (DESIGN § 21) — remaining owner calls,
  each trivially flippable (the implementation shipped with these
  defaults):
  **(b)** ship feature `replicated` **default-on** (implemented
  default-on, consistency with the store backends) or default-off while
  experimental? **(c)** liveness projection `Alive ∪ Suspect` (design
  default, flap-averse; implemented this way) or `Alive`-only (faster
  exclusion)? **(d)** is
  the **UDP** gossip carrier worth keeping on the roadmap (the `Runtime`
  seam allows it; the TCP design is unaffected either way)? **(e)**
  confirm the § 21.1 posture that `Ownership::Exclusive` is *advisory*
  under partition with this backend (implemented as such: the grant is
  placement-gated, no fencing) (strict fencing ⇒ store backend)?

## 16. Resolved questions

Decided owner calls, kept as requirement boundaries (history in DESIGN
and the git log):

- **Q4** Non-member clients and sending *from* a target id the sender
  does not host — deferred to v2, confirmed by the owner: v1 rejects
  client-side (`Error::NotHosted` / `Error::Unroutable`); a
  member-proxy shim is recorded future work (DESIGN § 17).
- **Q5** TLS timing for the peer transport — not in v1: plaintext
  inside the trusted network, the edge owns TLS (owner note
  2026-12-22, R-TRN-7). mTLS over raw TCP or an HTTPS-based carrier
  stays open via the transport seam; revisit scheduled February 2027
  (parent ADR-0007), rustls with the explicit ring provider when it
  lands.
- **Q9(a)** Replicated-backend SWIM engine — foca accepted (owner,
  2026-12-26; clustard ADR-0001 committed). The seed model is settled
  by R-SED-1..5: explicit `host:port` seeds, retry-forever join, exact
  self-filter, no single-node mode switch. Headless-Service
  compatibility investigated and confirmed (R-SED-5), so the
  `kube`-API seed source is dropped.
