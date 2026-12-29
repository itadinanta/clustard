# clustard — Design

Canonical record of design decisions and verified semantics, in the style
of rnkr-rs's `DESIGN.md`. Status markers: **[verified-in-rnkr]** = ported
from rnkr-rs and already verified there (Stage 1–2, tests green
2026-12-17); **[verified-in-clustard]** / **[verified]** = verified by
clustard's own suites (dated where verified); **[proposed]** = new in
clustard, pending its own verification (spikes/tests). Read
`docs/REQUIREMENTS.md` for the requirement ids (R-…).

Parent decision: `../../rnkr-rs/docs/adr/0001-cluster-architecture.md`
(Accepted, Q1–Q5 resolved). This library extracts D1 (DB membership), D2-c
(HRW) and D4 (lease CAS + epoch) and adds the ask/tell layer that replaces
D3's role for new users.

**Spike verification (2026-12-23).** `examples/benchmark` ran the ask/tell
fabric end to end on one node (loopback carrier, `StubStore`, lazy
activation): § 3.1 ephemeral allocation, § 4 placement, § 6 codec over a
live stream (the `Answer` body grammar — `from, target, status, payload`
— is now pinned by round-trip and incremental-framing tests in
`serialization/codec.rs`), § 7 send + receive paths including the routed
`Answer`, § 8 handshake, § 9.1 activation + per-target mailbox, § 11
start/shutdown, § 12 validation (50/50 pings, 0 failures). Status stays
**[proposed]** — single-node coverage only; multi-node churn, the TCP
carrier and Postgres remain untested *(this boundary has since been
retired: the Stage 2–5 suites recorded in § 18 cover the TCP carrier,
multi-node churn and every backend)*. Implementation deviations from the
text below (spike-local list in `examples/benchmark/DESIGN.md`):

- § 13 gained `Error::Remote` (remote handler `Err` + diagnostic bytes)
  and `Error::Config` (builder/validation failure).
- § 6: the pending-ask table correlates by `msg_id` alone (`Ack`/`Nack`
  carry no `from`; ids are unique per node incarnation, the entry stores
  the expected `from` for validation).
- § 6/§ 8: an unknown `msg_type` closes the connection instead of "Nack,
  connection kept" — without a body-length prefix the stream cannot be
  framed past it; a late/duplicate `Hello` likewise closes.
- § 8: inbound (accepted) connections are self-driving — the reader task
  owns the connection's outbound queue, and EOF or the node's stop
  signal ends the connection (dropping the queue ends the writer).
- § 8: keepalive `Ping`/`Pong` frames exist in the codec, but no timer
  sends them; connections are lazy and dropped on view change.
- § 9.1: single-flight activation is coarse — one gate per node sized by
  `max_concurrent_activations`, not per target id; per-target flights are
  a later refinement.
- § 8/§ 11: transport choice is a builder knob (`loopback_transport()`);
  the default is TCP (`TcpTransport::bind(addr, connect_timeout)`).

## 1. Positioning

clustard is a library, not a service. One crate:

- **Layer 1 — coordination** (extracted from rnkr-rs `rnkr-cluster`):
  identity, membership/lease store traits + Postgres/stub implementations,
  the pure HRW `ClusterView`, the node poll loop.
- **Layer 2 — fabric** (new): a framed binary protocol over TCP between
  cluster members, and the **ask/tell** client with delivery retries,
  NACK handling and correlated answers.
- **Layer 3 — application seam** (new): an activation **factory** plus
  per-target actor instances with tell/ask; clustard activates the target
  (create-or-drop, § 9.1) and delivers messages for the targets the
  node's view places on it.

**The parties of messaging are target ids, not nodes** (owner clarification
2026-12-22): a node hosts the target ids its view places on it plus the
ephemeral ids apps allocate on it, and every message is a target→target
exchange (`from`, `target`, payload). In rnkr-rs terms the parties are
`[partition+leaderboard_id]` values.

No rnkr-rs dependency; no serde in the crate (ADR-0003 spirit); no actix;
no HTTP **in v1** — the fabric codec stays carrier-agnostic so raw-HTTP /
WebSocket carriers and mTLS remain open future options (§ 6, § 8, § 17;
R-TRN-6/7, Q8). rnkr-rs may later adopt clustard for `rnkr-cluster` (§ 16).

## 2. Identity and hosting

**[verified-in-rnkr]** `NodeIdentity { name: String, boot_id: Uuid }`:
the **name** is the placement token (HRW input, restart-stable, StatefulSet
`POD_NAME`); the **boot id** is the incarnation token (minted at process
start, never persisted, equality-only). Every process start is a
new holder of everything, which is what closes the identity-reuse hole in
leases (ADR-0001 D1 refinement). Ported from rnkr-rs; boot-id minting
switched **UUIDv4 → UUIDv7** crate-wide with the replicated backend
(2026-12-26, § 21.2) so the greatest-boot projection tie-break is
byte-comparable.

**[proposed]** **The parties are target ids.** A node is a *host*: the set
of targets it serves is exactly what its current view places on it (§ 4,
R-PLC-5) plus the ephemeral targets allocated on request (§ 3.1).
Messages flow target→target; node identity exists for membership,
incarnation fencing and the connection handshake, never as a message
party.

**Reply addressing** (R-MSG-3): every message carries its sender's target
id (`from`), and a node originates messages only as a target it hosts
(R-ID-4) — so the `from` id's HRW owner *is* the sending node, and an
ask's answer, routed by the ordinary placement rules, arrives back at
the requester. Two ways to be a valid `from`: a domain target the view
places here, or an allocated ephemeral id (§ 3.1). The uniform send-time
check is `view.owner(from) == self` (§ 7) — allocated ids pass it by
construction, so there is no special case.

**HRW subset property** (basis of reply routing under churn): a target
owned by X under view V remains owned by X under every view V′ ⊆ V with
X ∈ V′ — peers with subset views therefore always route replies to the
same host. A peer whose view *gained* a member scoring higher for `from`
misroutes → the receiver has no pending ask for `(from, msg_id)` and
discards quietly → the requester's ask times out → the caller retries
(R-MSG-4/7). Accepted and documented; the same property bounds allocated
targets' lifetime (§ 3.1).

## 3. TargetId

**[proposed]** `TargetId(Vec<u8>)` — an opaque binary blob, capped by config
(default 1 KiB). No structure is imposed; apps that compose keys (e.g.
rnkr-rs's `(partition, id)`) do so with their own framing *before* handing
bytes over, so placement stays a pure function of bytes (§ 4).
`Clone + Eq + Hash + Ord`, cheap, `Debug` as escaped hex.

### 3.1 Allocation — ephemeral targets (R-PLC-7..10)

**[proposed]** The app can ask the node for a target id that hashes *here*
— a reply identity for client code with no domain target (owner
clarification 2026-12-22: **explicit, application-requested allocation**;
the earlier implicit per-node "home key" is superseded):

```text
candidate = prefix? ‖ node_name ‖ 0x00 ‖ boot_id_bytes ‖ nonce_be32
alloc():  random-start counter nonce; first winner of
          view.owner(candidate) == self      (probe cap § 12)
```

- Cost: expected N candidates × N member hashes for N members —
  microseconds; fails only `AllocExhausted`, or `NoView` on an empty
  first view.
- The boot id inside the id: a restart's allocations are fresh ids, so
  stale traffic addressed to a previous incarnation's ids lands in an
  empty registry and dies quietly.
- **Pure placement**: no store write, no coordination, no peer message.
  The node keeps the id in a local ephemeral registry (capacity § 12);
  the `EphemeralTarget` handle is RAII — dropping it unregisters. Nothing
  global needs cleanup: an unknown id simply meets the factory, which
  refuses it (§ 9.1), or fails placement elsewhere (discard rule).
- **Guarantee** (R-PLC-9): owned by this node under the allocating view
  and every subset view still containing it — membership *removal* can
  never move an allocated id (HRW monotonicity, § 2). Membership
  *addition* can: nothing fences future members into or out of placement,
  so this bound is inherent, not an implementation gap.
- **Move-out**: applying a new view scans the ephemeral registry; ids the
  new view no longer places here fire a `watch_moved` signal + warn log.
  Inbound frames then hit the ordinary discard rule (§ 7), and in-flight
  asks fail through the ordinary timeout path; the app's recovery is to
  re-allocate — ids are cheap. Ergonomics sugar (auto re-alloc,
  indirection records) is open question Q6 (REQUIREMENTS § 15).
- **Never leased** (owner ruling 2026-12-22, R-PLC-10): ephemeral ids are
  coordination-free — no lease-table write, ever. Consequence: when a
  view change moves the id away, inbound and return traffic hits the
  ordinary discard rule and in-flight asks time out — an **accepted
  reliability limitation**, not a bug. Durable reply delivery
  (AMQP/RabbitMQ-style queues or store-and-forward) is the recorded
  remedy, deliberately out of the initial stages (§ 17).
- **Factory interaction**: activation fires for inbound messages to any
  owned, not-live target (§ 9.1) — including ephemeral-shaped ids this
  node never allocated (stale or spoofed). Apps whose factory creates
  domain state per id (rnkr-rs: leaderboards) must refuse foreign-shaped
  ids: frame domain targets with a distinguishing prefix or tag byte so
  `activate` can tell them apart.
- **Uniqueness**: node name + boot id + random-start nonce make
  cross-node and cross-incarnation collisions negligible; there is no
  global uniqueness *claim* — a target id is just bytes.

## 4. ClusterView and placement

**[verified-in-rnkr]** Structure and mechanics ported from
`rnkr-cluster/src/view.rs`; one change: keys are **bytes**, not strings.

- `Member { node_id: String, boot_id: String, address: String }` — the
  store's row shape; liveness is the store-side TTL and never part of it.
- `ClusterView::new(members)`: sort by `(node_id, boot_id, address)`, hash
  the sorted rows to one `u64` = **content hash**; equality of hashes is
  the only change signal (no stored generation — TTL expiry changes the
  set without writes).
- Placement: `owner(target) = argmax over live members of score(name,
  target)`; ties break to the lexicographically smallest `node_id` (sorted
  rows + strict `>`). `None` only for the empty view.
- **Hash (pinned)**: xxHash64, fixed seed **`0x434C5354` ("CLST")** over
  length-prefixed fields — each field written as its 8-byte LE length then
  its bytes (rnkr-rs framing; the seed differs: clustard is its own
  protocol, § 16). Never `std` `DefaultHasher` (unspecified algorithm/key).
  `score = xxh64(seed, field(name) ‖ bytes(target))`.
- Golden vectors pin seed, framing, scores and content hashes; changing
  any of them is a coordinated-rollout event, not a silent one.

## 5. Persistence seam — traits

**[verified-in-rnkr]** Ported from `rnkr-cluster/src/store.rs`, generalized:
`BoardKey` → `TargetId`, `LeaderboardLeaseStore` → `LeaseStore`. Two
traits, one implementation type per backend implementing **both**
(ADR-0001 D1 refinement #4).

```text
trait MembershipStore { heartbeat(me, ttl); members() -> live rows; leave(me); }

trait LeaseStore { try_acquire(target, me, ttl) -> Option<Epoch>;
                   renew(me, targets, ttl) -> still-held set;
                   release(target, me); release_all(me); }
```

- All expiry **store-side** (`now()` / row TTL); node clocks never enter
  the protocol. `Epoch = i64`. Holder identity is the pair
  `(node_id, boot_id)`. Release **expires and keeps the row** (epoch
  monotonicity, ADR-0001 D4 amendment).
- `Error::Store(String)` + `Result<T>` alias.
- Implementations: `PostgresStore` (§ 14), `StubStore` (single-node:
  self-row on heartbeat, epoch-1 grants, no-op releases — one code path
  for both modes), `MemoryStore` (feature `test-util`, **landed
  2026-12-25**): a shared `Arc`-behind-Mutex pair of tables on the
  **tokio clock**, so paused-time tests drive expiry deterministically;
  per-handle advertise addresses (`with_address`) mirror one store
  instance per node. Statement-for-statement parity with
  `postgres.cluster` is held by `tests/memory_store.rs` (the
  `tests/postgres_store.rs` semantics ported). MemoryStore is test-only;
  production seams stay Postgres (§ 14) and Cassandra (§ 19) via the same
  trait pair. A gossip-converged `ReplicatedStore` (§ 21, `[verified]`,
  feature `replicated`) implements the same trait pair over in-memory
  replicas with **no external store**, accepting the
  coordination deviations § 21.1 itemizes.

## 6. Wire protocol

**[proposed]** Framed binary over TCP (v1's carrier). No serde, no
compression, no HTTP in v1. All integers big-endian.

**Carrier-agnostic codec** (R-TRN-6): the frame grammar below is defined
over an abstract duplex byte stream, not over a socket type. The split is
already visible in the type table: the preamble (`Hello`) and the
connection-local frames (`Ack`/`Nack`) map onto a carrier's own
connection or request/response mechanics, while the routed frames
(`Tell`/`Ask`/`Answer`) are self-contained. A **raw-HTTP** carrier
(one frame exchange per request/response — not REST) or a **WebSocket**
binary-frame tunnel (owner note 2026-12-22, Q8) can therefore reuse this
codec unchanged; carrier headers stay reserved for out-of-band metadata
(authentication, tracing) and are never placement or identity inputs.

```text
frame   := header body
header  := magic u32 (0x434C5354) | version u8 (=1) | msg_type u8
         | flags u16 (=0, reserved) | msg_id u64          -- 16 bytes
blob16  := len u16 | bytes        blob32 := len u32 | bytes
```

| type | name | body | routed? |
|---|---|---|---|
| 1 | Hello | node_name blob16, boot_id bytes[16] | no (connection preamble) |
| 2 | Ping | — | no |
| 3 | Pong | — | no |
| 4 | Ack | — | no (connection-local) |
| 5 | Nack | reason u8, hint blob16 (believed owner node name, may be empty) | no (connection-local) |
| 6 | Tell | from blob16, target blob16, payload blob32 | yes |
| 7 | Ask | from blob16, target blob16, payload blob32 | yes |
| 8 | Answer | from blob16 (= the request's target), target blob16 (= the request's from), status u8, payload blob32 | yes |

- **Routed frames** carry the `from` party and the target that placement
  decides on; the receiver applies the ownership check + discard rule
  (§ 7). **Answer is a routed frame**, not a connection-local reply —
  this is R-MSG-3's "reply to the sender's target id" made literal; the
  alternative (respond on the inbound connection) was rejected because it
  couples correctness to connection lifetime and breaks the symmetric
  routing model.
- Type 8 is named **Answer**, pairing with Ask (owner ruling 2026-12-24,
  formerly `Response`): a naming change only — the wire type code 8 and
  the body grammar are unchanged.
- Ask has **no separate reply_to field**: `from` *is* the reply
  destination (R-MSG-3, R-ID-4). The send-side check
  `view.owner(from) == self` makes every legal sender reachable for
  replies with no special case.
- `msg_id` is chosen by the requester of the exchange and echoed by Ack /
  Nack / Answer; pending-ask correlation is `(from target, msg_id)` —
  the table lives on the node hosting the `from` id; requesters pick ids
  uniquely per incarnation (atomic counter seeded from a boot random).
- Nack reasons: `NotOwner`, `Busy`, `NotAccepted` (shutdown/malformed/
  oversized/activation refused), `Unknown`. `NotOwner` and `Busy` are
  retryable; `NotAccepted` is **not** (the app refused, not the
  placement).
- Caps (§ 12): `target` ≤ max-target, `payload` ≤ max-payload, total frame
  ≤ max-frame; violations are `NotAccepted` Nacks or connection drops
  before partial delivery (R-TRN-5).
- Version mismatch (header): reply `NotAccepted`, drop the connection
  (R-TRN-4). Unknown `msg_type`: `NotAccepted` Nack, connection kept.

## 7. Routing and delivery

**[proposed]** The sender owns placement intelligence; the receiver owns
the discard rule (R-MSG-4/5). No hop counter, no receiver forwarding in
v1 (open question Q2): rnkr-rs needed the hop-guarded HTTP proxy because
its clients are external; here the sender *is* the library and can retry.

**Send path** (`ask`/`tell`):

1. `owner = view.owner(target)`; empty view → attempt fails immediately
   (`Placement` error class), caller-visible.
2. Ensure the peer connection (dial lazily with connect timeout); encode
   frame; write to the peer's bounded outbound queue (R-MSG-8 backpressure
   on our side too). The ensure-and-write step rides the **remaining send
   budget** and the dial-side `Hello` read is bounded by
   `connect_timeout` [verified 2026-12-29]: a stale membership row can
   point at a process that still accepts TCP on the old port but never
   handshakes (graceful shutdown keeps the listener bound until the node
   handle drops), so an unbounded handshake would freeze the send past
   its deadline instead of surfacing a retryable failure.
3. Tell: await `Ack`; Ask: await `Answer` **or** a connection-local
   `Nack`. On `Nack(NotOwner)`/`Nack(Busy)`/timeout/connect-failure:
   refresh the view (await the next poll or force one), recompute the
   owner, retry — up to the attempt budget with the configured backoff.
   `Nack(NotAccepted)` goes straight to the caller (no retry: an
   app-level refusal plus deterministic placement makes elsewhere
   pointless).
4. Budget exhausted → explicit error (`PlacementExhausted`, `Unreachable`,
   `Timeout`): never Ok-and-lost (R-MSG-4). Pre-flight:
   `view.owner(from) != self` → `NotHosted`, no attempt made (R-ID-4).

**Self-delivery bypass** (`Config::local_bypass`, default `true`
[verified] by `tests/local_bypass.rs`): when placement resolves the
owner to this node, the attempt skips steps 2–3's carrier — the
envelope goes straight to the local registry and an ask's reply
arrives on the envelope's respond channel instead of the pending
table. Acceptance, refusal and `Busy`-retry semantics are identical
to the wire receive path; only the carrier differs. `local_bypass =
false` restores uniform wire routing for every message, self-owned
included. The receive path is uniform either way: frames arriving
from peers always traverse a connection.

**Receive path** (routed frame):

1. Hello must be first on a connection (§ 8); framed before that → drop.
2. Ownership check: `view.owner(target) != self` → discard +
   `Nack(NotOwner, hint=owner)` on the connection. A node MAY discard
   without the Nack (R-MSG-5); Nacking is what makes retries converge
   promptly and is the reference behavior.
3. **Activation** (§ 9.1): target has a live mailbox → enqueue. Not live
   → single-flight `factory.activate(target)` under the activation
   timeout; concurrent messages for the same target queue in a bounded
   pending slot (slot full, or the node over the live-target /
   concurrent-activation caps → `Nack(Busy)`). Refused (`None`) or timed
   out → `Nack(NotAccepted)`: the message is dropped, the app declined
   it (R-PLC-11/12).
4. **Acceptance**: for **Tell**, `Ack` after the message is queued to the
   activated target's mailbox — success now means the application took
   responsibility (R-MSG-4, R-PLC-12). Crash after that point is
   durability, out of scope (§ 17).
5. **Ask**: the target's result becomes an `Answer` frame routed to the
   request's `from` — i.e. the responder sends through the send path
   (§ 7 send) with its own retry budget; the requester correlates by
   `(from, msg_id)`. Handler error → `Answer(status=Error,
   payload=diagnostic bytes)`; handler panic → status Error (the task is
   isolated; the target re-activates on the next message, § 9.1).
6. **Answer**: pending table lookup by `(target(=request's from),
   msg_id)` — unknown/expired → discard quietly (late answer, R-MSG-7;
   duplicate answer; a reply to a rescheduled ephemeral id lands here
   too, R-PLC-10). Known → resolve the waiter's `oneshot`; first answer
   wins, later duplicates discarded (R-MSG-6).

**Delivery semantics, stated exactly** (R-MSG-4/6):

| property | v1 guarantee |
|---|---|
| who | a node that considers itself the owner (per *its* view) |
| how many | ≥ 1 once the send reports success; duplicates possible under retries and split views (at-least-once) |
| divergence | while views disagree, sends may NACK-loop until convergence; bounded attempts then error — the cluster's *eventual* single-owner agreement comes from the lease layer when the app enables it (§ 10) |
| order | none (mailbox FIFO from enqueue onward; single writer per target, § 9.1) |
| receiver crash after Ack | in-flight message lost (no durability; § 17) |
| payload integrity | TCP + frame caps; no app-level checksum (v1) |

## 8. Connections

**[proposed]** One persistent connection per peer pair, dialed lazily by
the side with traffic (either direction carries routed frames). Per
connection: a reader task (decode → dispatch), a writer task draining a
bounded queue (`mpsc`), reconnect with exponential backoff + jitter, idle
`Ping`/`Pong` keepalive (interval ≤ poll interval). On view change the
poll loop closes connections to departed members (§ 5 R-MEM-6).

Handshake: first frame `Hello { node_name, boot_id }`. The receiver
compares against its view's row for that name: match → serve; mismatch
(newer boot id than the view — heartbeat in flight) → serve with a
warning; stale boot id → **log and serve anyway by default** (rejecting
could lock out a peer whose view is fresher than the store's; strict
rejection is a config option, open question Q3). A name not in the view at
all → connection refused.

**Establishment seam** (R-TRN-6/7): dial/accept is the boundary between
"obtain a byte stream to/from peer X" and everything above it (reader /
writer tasks, handshake, dispatch). v1 implements it with a plain
`TcpStream`; the seam keeps **TLS/mTLS** (rustls/ring, Q5 — a certificate
naming the node name cross-checked against the membership row, never
replacing the `Hello` handshake) and alternative carriers (WebSocket
tunnel, raw HTTP, Q8) open without touching delivery semantics.

## 9. Node, client and the target-actor seam

**[proposed]** Sketch (names final-ish; `async-trait` for object safety,
matching the parent project's pattern):

```rust
#[async_trait]
pub trait Factory: Send + Sync + 'static {
    /// First message for a target this node owns but has not activated:
    /// create or load it, or None to refuse (the message is dropped).
    async fn activate(&self, target: TargetId) -> Option<Arc<dyn Target>>;
}

#[async_trait]
pub trait Target: Send + Sync + 'static {
    async fn tell(self: Arc<Self>, ctx: MsgCtx, payload: Vec<u8>);
    /// Err payload = diagnostic bytes carried in Answer(status=Error).
    async fn ask(self: Arc<Self>, ctx: MsgCtx, payload: Vec<u8>) -> Result<Vec<u8>, Vec<u8>>;
}

pub struct MsgCtx {
    pub from: Option<TargetId>,  // the sending party's target id
    pub msg_id: u64,
    pub epoch: Option<Epoch>,    // set while the target is lease-held (§ 10)
}

pub struct ClusterNode; // builder: identity, advertise_addr, store,
                        // factory, config → .start() -> Arc<ClusterNode>
impl ClusterNode {
    pub fn client(&self) -> Arc<Client>;       // the initialized client (R-ID-3)
    /// Ephemeral reply id hashing here (§ 3.1); RAII handle — dropping
    /// it unregisters.
    pub async fn allocate(&self) -> Result<EphemeralTarget>;
    pub async fn shutdown(&self);
}
pub struct EphemeralTarget { pub id: TargetId /* .. private guard */ }

impl Client {
    pub async fn tell(&self, from: &TargetId, target: TargetId, payload: Vec<u8>) -> Result<()>;
    pub async fn ask(&self, from: &TargetId, target: TargetId, payload: Vec<u8>) -> Result<Vec<u8>>;
    /// Sugar: allocate internally, ask, drop the handle.
    pub async fn ask_anon(&self, target: TargetId, payload: Vec<u8>) -> Result<Vec<u8>>;
}
```

The client is only obtainable from a running node (initialization with
id + boot id **is** the capability, R-ID-3). `from` must be a target this
node hosts — a domain id the view places here, or an `EphemeralTarget`
(valid by construction); anything else fails with `NotHosted` before any
network attempt (R-ID-4). Per-call ask timeout: builder sugar on the
client (`ask_with(target, payload).timeout(d)`); it must cover a cold
activation (§ 12). `MsgCtx.from` is routing metadata, **not
authenticated** under v1 plaintext (§ 8, Q5).

### 9.1 Activation and per-target actors

**[proposed]** Each node keeps a live-target registry: `target bytes →
mailbox` (bounded `mpsc` + one handler task).

- **First message** for an owned, not-live target → single-flight
  activation: one `factory.activate(target)` call under the activation
  timeout; concurrent messages for the same target queue in a bounded
  pending slot (full → Nack `Busy`). Success: the mailbox task starts and
  the queued messages drain FIFO.
- **Refusal** (`None`), activation timeout, or the node caps (max live
  targets, max concurrent activations) → drop with non-retryable
  `NotAccepted`, or `Busy` (R-PLC-12, § 7).
- **Single writer per target** (R-MSG-11): exactly one task processes a
  live target's mailbox — the rnkr-rs single-owner-task invariant
  (parent ADR-0004) arrives as a library property. Not an ordering
  guarantee across the network (R-MSG-10).
- **Halt-unload**: a panic, or lease loss under `Ownership::Exclusive`
  (§ 10), stops the task and removes the registry entry; the next
  message re-activates (apps that persist recover through the factory's
  load path).
- The factory sees **all** owned target bytes — including foreign-shaped
  ids (stale ephemeral, spoofed) — and must refuse what it must not
  create (§ 3.1).

**Relationship to actor frameworks.** The seam is a virtual-actor model:
HRW placement ≈ Akka Cluster Sharding's shard allocation, activation ≈
entity spawn, per-target mailbox ≈ actor mailbox, halt-unload ≈
supervision, ephemeral allocation ≈ spawning a locally addressable
actor. The **model is adopted; the actix dependency is not** (open
question Q7): `actix-rt` would impose a `System` runtime on embedding
apps, actix's remote-actor envelopes (rkyv ser/de) collide with the
hand-rolled wire codec and the no-serde constraint, and rnkr-rs already
runs hand-rolled single-owner tasks per leaderboard — the same shape,
proven. Wire protocol and placement are independent of this choice.

## 10. Leases and exclusive ownership

**[verified-in-rnkr]** The lease store mechanics (§ 5).
**[verified 2026-12-29]** Policy knob on the node/handler (REQ R-LSE-6),
wired into the registry and poll loop (Stage 4, G1; `Exclusive` is
store-agnostic — with the `replicated` backend the same flow runs against
the lease replica and exclusivity stays **advisory**, § 21.1 / Q9(e)):

- `Ownership::View` (default): accept every target the view places here.
  At-least-once, split-view duplicates possible. The lease table is
  never touched and `MsgCtx.epoch` stays `None`.
- `Ownership::Exclusive`: a **pre-activation lease gate** — before a
  target's mailbox exists, under the registry's `live` lock: re-check
  placement against the node's current view (a delivery that
  pre-flighted on a stale view is refused here, so a move-out release
  can never be silently re-acquired), then acquire-or-renew with the
  one conditional write (§ 5). Accept only while held. Not held — a
  live foreign incarnation — → `Nack(NotAccepted)`, terminal (§ 12);
  a store failure or one exceeding the activation budget →
  `Nack(Busy)`, retryable: a flaky coordination backend never freezes
  the registry.
- **Renewal rides a dedicated `lease_renew` interval arm** of the poll
  loop (batched, like rnkr-rs), not the membership tick; under `View`
  the arm is inert. Rows the store no longer matches are **lost**:
  halt + release.
- On loss **halt + unload** (registry entry removed, § 9.1; subsequent
  messages re-activate through the lease gate and `Nack(NotAccepted)`
  while it is not held) until re-acquired.
- **Release rides halt** — panic, lease loss and move-out share the one
  release site. The store's `(node_id, boot_id)` holder guard makes
  releasing a stolen row a provable no-op, and releasing our own row
  expires it while the epoch lineage stays monotonic (§ 5).
- **Move-out ordering** (§ 11): on a view change the ephemeral scan
  runs, the node swaps the view, then the leased pass halts + releases
  every epoch-granted mailbox the new view no longer places here —
  scan + halt under a single `live` guard, atomic against the dispatch
  gate — so the new owner's acquire must not wait for our TTL.
- The granted `Epoch` is stamped into `MsgCtx.epoch` by the **owner** on
  every delivery so apps can stamp their own durable state — this is
  exactly rnkr-rs's WAL fencing, generalized.
- **Ephemeral targets are excluded from the lease path** (R-PLC-10):
  `Ownership::Exclusive` governs domain targets only; allocated ids are
  never written to the lease table. Their placement bound is the HRW
  subset guarantee plus the accepted discard-on-move limitation —
  exclusion semantics would require coordination these ids deliberately
  avoid.

The poll loop's view-change behavior mirrors rnkr-rs
`ClusterLocator::apply_view`: swap the view on content-hash change,
unload-and-release targets that moved away. Verified by
`registry.rs::exclusive_tests` (unit, paused clock), the fabric cases
`exclusive_lease_refuses_a_second_live_holder` (membership-partitioned
nodes over one shared lease table) and
`grow_view_move_out_releases_the_lease` (`tests/fabric_memory.rs`),
`exclusive_stamps_the_stub_epoch_both_modes` (`tests/local_bypass.rs`)
and the live-Postgres epoch lineage `exclusive_lease_epoch_lineage`
(`tests/fabric_postgres.rs`).

## 11. Node lifecycle

**[verified-in-rnkr]** Poll loop ported from `ClusterLocator`: start =
first heartbeat + first view fetch (placeable before serving) + spawn
loop (allocation is on demand, § 3.1 — no boot-time home search); per
tick: heartbeat, members poll, apply view on hash change (§ 10 ordering:
ephemeral unregister scan, swap, then the leased halt + release pass
under `Exclusive`, close departed peers). Lease renewal rides its own
`lease_renew` interval arm of the loop (batched; lost → halt + release;
inert under `View`) **[verified 2026-12-29]**. The loop checks the stop
flag at the *top* of each iteration, not only via `watch::changed()` (the
rnkr-rs hung-test lesson).

`shutdown()` **[verified]** = stop loop → stop accepting (Nack
`NotAccepted`) → drain or NACK inbound queue → `release_all` → `leave` →
close peer connections → drop pending asks with `Shutdown`. The
epoch-lineage takeovers in the § 10 suites prove the `release_all` +
`leave` legs (a survivor takes kept rows at the bumped epoch without
waiting for the TTL).

## 12. Configuration

One plain `Config` struct, defaults as the table in REQUIREMENTS § 12; the
library imposes no config format (the parent project layers TOML/env/CLI at
its binary boundary). Validation at construction: TTLs > 0, lease TTL ≥
renew interval, poll interval ≤ membership TTL (heartbeats must outrun
expiry), activation timeout > 0, per-target mailbox capacity > 0, ask
timeout ≥ activation timeout (a cold activation must be able to finish
inside a default ask).

## 13. Errors

**[proposed]**

```text
enum Error {
  Store(String),        // coordination store failed
  NoView,               // no live member set yet (or store unreachable)
  Unreachable(String),  // peer connect/write failed
  PlacementExhausted,   // retries used up; view never agreed on a reachable owner
  Timeout,              // ask: answer deadline; tell: ack deadline
  Busy,                 // mailbox / pending slot full after retries
  NotAccepted,          // receiver's app refused (shutdown, malformed,
                        // version, size, activation returned None)
  NotHosted,            // `from` target not placed on this node (R-ID-4)
  AllocExhausted,       // ephemeral allocation probe cap hit (§ 3.1)
  TooLong { field, len },// target/payload over the configured cap
  Shutdown,             // node is shutting down
}
```

Library-internal retries absorb transient Nacks; the enum above is what
callers see.

## 14. Postgres coordination store

**[verified-in-rnkr, schema generalized]** Ported from
`rnkr-cluster/src/postgres_store.rs` + the `postgres.cluster` catalog in
`query/queries.toml`. One type implements both traits over one deadpool
pool; DDL auto-creates (`CREATE SCHEMA IF NOT EXISTS`, tables
`IF NOT EXISTS`).

```text
members(node_id text PRIMARY KEY, boot_id text NOT NULL,
        address text NOT NULL, expires_at timestamptz NOT NULL)

leases(target bytea PRIMARY KEY,          -- the general target blob
       node_id text NOT NULL, boot_id text NOT NULL,
       epoch bigint NOT NULL, expires_at timestamptz NOT NULL)
```

Statements (from rnkr-rs, verified live on PostgreSQL 19 2026-12-16/17 —
the only textual change is `target` as `bytea` instead of `board_key
text`):

- `heartbeat`: upsert on name, replacing boot id (incarnation takeover).
  The row's `address` is the **store's own advertise address** (given at
  `connect`, symmetric with `StubStore::new`) — it belongs to the process,
  not the per-boot identity, so `NodeIdentity::address` never enters the
  row.
- `members_select`: `WHERE expires_at > now() ORDER BY node_id`.
- `leave`: `DELETE … WHERE node_id = $1 AND boot_id = $2` (boot-guarded).
- `acquire`: single `INSERT … ON CONFLICT (target) DO UPDATE … WHERE
  expired OR holder-pair … RETURNING epoch` (epoch bumps only on holder
  change; the `CASE` keeps the epoch on holder-identity self-renewal —
  dropping it silently re-bumps epochs, caught live 2026-12-24).
- `renew`: batched `UPDATE … WHERE holder-pair AND target = ANY($n)
  RETURNING target` (returned = still held; the bytea array binds as
  `Vec<&[u8]>`).
- `release`/`release_all`: `UPDATE … SET expires_at = now()` — expire,
  keep the row (epoch monotonicity).
- TTL params: `$n::bigint * interval '1 millisecond'` (a bare `$n` infers
  `numeric` and breaks tokio-postgres `i64` serialization — the rnkr-rs
  lesson; and the bigint is **milliseconds** — a microsecond value with
  a millisecond interval multiplies every TTL by 1000, caught live
  2026-12-24).
- SQL lives in the workspace-root catalog `query/queries.toml`
  (`[postgres.cluster]`, `statements` + `ddl`), embedded via `include_str!`
  and rendered at connect (the parent project's catalog convention).
- DDL index names must stay **unqualified** — `CREATE INDEX` rejects a
  schema-qualified *index* name (the `ON` target is qualified); the
  catalog therefore renders `[prefix]members_expires` style names via
  dedicated `{members_name}`/`{leases_name}` placeholders.

**[verified-in-clustard 2026-12-24]**: the whole section above runs green
against the dev PostgreSQL 19 in `tests/postgres_store.rs`
(`CLUSTARD_POSTGRES_TEST=1`, fresh schema per test) — TTL expiry,
boot-guarded leave, CAS epoch lineage, expiry steal, batched renew
lost-row detection, release lineage, and arbitrary-binary `target`
round-trips; plus the three-node e2e in `tests/fabric_postgres.rs`
(three stores on one schema, real loopback TCP).

## 15. Crate layout

Directory per architectural module (owner reorganization 2026-12-22;
public items re-exported at the crate root, so `clustard::ClusterNode`
and `clustard::api::ClusterNode` name the same type):

```text
clustard/
  Cargo.toml            # single crate; features: postgres, cassandra,
                        # redis, test-util (all default); gossip (proposed,
                        # § 21)
  query/queries.toml    # SQL catalog (postgres.cluster)
  src/
    lib.rs              # module decls + root re-exports, crate docs
    core/               # common basics
      config.rs         # Config + validation
      error.rs          # Error, Result
      identity.rs       # NodeIdentity
      target.rs         # TargetId
    topology/           # cluster topology — the node lease table
      membership.rs     # MembershipStore trait, Member
      stub.rs           # single-node stub pair
      memory.rs         # test-util in-process store pair
      postgres.rs       # PostgresStore (feature postgres)
      cassandra.rs      # CassandraStore (feature cassandra, § 19)
      redis.rs          # RedisStore (feature redis, § 20)
      replicated/       # ReplicatedStore (feature replicated, § 21,
                        # [verified 2026-12-26]) — see § 21.7 for the
                        # file split
        mod.rs          # both trait impls + swarm/service spawn
        swim.rs         # foca Identity/Runtime + hand-rolled foca
                        # Codec, swim loop, member projection
        service.rs      # gossip listener (§ 6 frames), dial pool,
                        # digest exchange
        state.rs        # lease replica: LWW merge, floors, seq, digests
        seeds.rs        # seed list (host:port), resolver seam,
                        # self-filter, retry-forever join loop
    mapping/            # target → node mapping
      view.rs           # ClusterView, HRW score, content hash (+ golden tests)
      lease.rs          # LeaseStore trait (target lease table), Epoch
    serialization/
      codec.rs          # frame codec, caps (crate-internal)
      replicated.rs     # lease-row + digest wire codec (feature
                        # replicated, § 21.7)
    transport/          # message transport (crate-internal)
      peer.rs           # establishment seam: Transport, TcpTransport
      connection.rs     # peer conns: reader/writer tasks, handshake, pool
    routing/
      registry.rs       # live-target actors, activation single-flight,
                        # ephemeral registry
    api/
      node.rs           # ClusterNode: poll loop, shutdown
      client.rs         # Client: ask/tell, pending table, retries
  tests/                # integration: view golden, codec, 3-node fabric (memory store)
```

Note: the `LeaseStore` **trait** is mapping (the target lease table)
while its **implementations** sit beside the backend types in
`topology/` — one type per backend implements both traits (ADR-0001
"D1 refinement"), so the impl blocks follow the backend, not the trait.
`serialization/` and `transport/` are `pub mod` shells around
crate-internal items; callers reach them only through `api/`.

Dependencies (resolve with `cargo add`, hoist to `[workspace.dependencies]`
if it becomes a workspace): `tokio`, `async-trait`, `twox-hash`, `uuid`
(v4), `tracing`, `thiserror`; postgres feature: `deadpool-postgres`,
`tokio-postgres` + `tokio-postgres-rustls`/rustls with the **ring**
provider (parent ADR-0007), `toml_edit` (parse-only catalog reader);
cassandra feature: `scylla`; redis feature: `redis`; `replicated`
feature: `foca` (`std` only — no serde, no postcard codec, § 21.7,
clustard ADR-0001) plus `bytes` and `rand` (promoted from dev-only,
seeded `SmallRng`); dev: `clap` for example CLIs. No serde
(R-CMP / ADR-0003 spirit).

## 16. Adoption by rnkr-rs (later, non-goal for v1 code)

Mapping a rnkr-rs board to a clustard target:
`TargetId = len_be32(partition) ‖ partition ‖ len_be32(id) ‖ id` — a
stable, reversible byte framing, distinguishable from the ephemeral id
shape so `activate` can refuse foreign ids (§ 3.1).

**Request flow** (owner-described 2026-12-22):

1. The REST handler receives a request for a leaderboard → builds the
   `TargetId`, serializes the `Command` to payload bytes (serde stays at
   the rnkr-rs boundary, ADR-0003).
2. `let reply = node.allocate()?;` then `client.ask(&reply.id,
   board_target, cmd_bytes).await` — one logical round trip:
   `ask(→leaderboardId, <command payload>, ←<ephemeral_sender_id>)`.
3. Receiving host: the view places the board here; not live →
   `factory.activate(board_target)` loads the `PersistentLeaderboard`
   (WAL replay from postgres) or creates a new empty one; the target
   actor *is* the existing single-owner task.
4. The command is deserialized and applied; the result becomes an
   `Answer` routed back to `reply.id`; the waiter resolves; the REST
   handler answers; the ephemeral handle drops (RAII).
5. `ClusterLocator`'s lazy open + the hop-guarded proxy retire in favor
   of placement + activation + NACK retry. Lease epochs under
   `Ownership::Exclusive` feed the WAL fencing stamping (§ 10).

| rnkr-rs today | clustard |
|---|---|
| `LeaderLocator` lookup + lazy `PersistentLeaderboard` open | `view.owner` + `Factory::activate` (§ 9.1) |
| single-owner task + mpsc per board | `Target` actor with bounded mailbox (§ 9.1) |
| hop-guarded HTTP proxy (frontend) | ask/tell NACK + sender retry (§ 7) |
| `PostgresLeaseStore` epoch → WAL fencing | `Ownership::Exclusive` → `MsgCtx.epoch` (§ 10) |
| `(partition, id)` board key | domain-framed `TargetId` (above) |

Consequences:

- clustard pins seed `0x434C5354`; rnkr-rs pins `0x524E4B52` — adoption
  reshuffles board placement **once** (coordinated rollout, R-CMP-3).
- REST ask timeouts must exceed the worst cold activation (WAL load)
  time; an ephemeral id rescheduled mid-ask times out and the HTTP
  request fails retryably — the same posture as today's
  `503 + Retry-After`.
- rnkr-rs Stage 3 (Cassandra stores) lands in clustard as a
  `CassandraStore` implementing the same trait pair (row TTL + LWT CAS)
  rather than in rnkr-rs. **Landed 2026-12-24** (§ 19).

## 17. Deferred / future

- Durability: store-and-forward or app-level WAL acks (clustard stays
  routing-only; the app decides).
- Durable reply delivery for ephemeral targets (AMQP/RabbitMQ-style
  queues or store-and-forward) to remove the reschedule-discard
  limitation — owner note 2026-12-22: explicitly not for the initial
  stages (R-PLC-10).
- Passivation: idle eviction of live targets with an app unload callback
  (the Akka passivate analogue).
- Ordering per target (sequence numbers + app-side buffering).
- Fan-out tell mode (Q1); receiver forwarding (Q2).
- Non-member clients via a member-proxy shim (Q4).
- TLS / mTLS on the peer transport (rustls/ring when it lands; Q5,
  R-TRN-7 — the § 8 establishment seam keeps both the raw-TCP variant and
  the HTTPS-based-carrier variant open).
- Alternative carriers: raw HTTP (one frame exchange per request/
  response, not REST) and WebSocket tunneling — custom headers for
  out-of-band communication and authentication (owner note 2026-12-22;
  R-TRN-6, Q8 — the § 6 codec is carrier-agnostic by design).
- Gossip membership as an alternate `MembershipStore` implementation —
  designed in § 21 (with the lease table replicated alongside); the
  parent's D1 posture (ADR-0001 there: DB table first, gossip
  second-best) is untouched — § 21 is an opt-in backend, not a default.
- QUIC / stream multiplexed transport (would ride the § 8 seam; a UDP
  carrier for the § 21 gossip port is the nearer variant of this —
  clustard ADR-0001 open question).

## 18. Implementation stages

1. **Stage 1 — coordination core**: `identity`, `target`, `view` (+golden
   vectors), store traits + `StubStore` + `MemoryStore`, node poll loop
   (no transport), `Config`. Unit tests green.
2. **Stage 2 — fabric**: `proto` (+round-trip/corruption tests),
   `transport`, `client` (ask/tell + ephemeral allocation), factory/
   activation + per-target dispatch (`registry`); 3-node in-process
   integration suite on loopback TCP. This is the differentiating layer;
   it lands fully CI-testable with `MemoryStore`. **`MemoryStore` and
   its always-running suites landed 2026-12-25**: `tests/memory_store.rs`
   (store semantics on the paused tokio clock, parity with
   `tests/postgres_store.rs`) and `tests/fabric_memory.rs` (three
   memory-backed nodes + real loopback TCP, reproducing the ping/
   roundrobin scenarios plus the churn cases: crash reroute after the
   membership TTL, stale-view `Nack(NotOwner)` → view refresh → retry).
3. **Stage 3 — Postgres store**: `topology/postgres.rs` + `query/queries.toml`
   catalog, live suite `CLUSTARD_POSTGRES_TEST=1` (CAS/expiry/epoch
   semantics + 3-node e2e against compose PG 19). **Landed 2026-12-24**:
   backend suite `tests/postgres_store.rs` + three-node fabric suites
   `tests/fabric_postgres.rs` (live PG, real TCP) and
   `tests/fabric_single_node.rs` (stub + loopback), both reproducing the
   `benchmark` example's ping (named + ephemeral) and roundrobin
   behaviors as assertions. The Cassandra backend (§ 19) landed the
   same day with its own live suites (`tests/cassandra_store.rs`,
   `tests/fabric_cassandra.rs`, `CLUSTARD_CASSANDRA_TEST=1`), the Redis/
   Valkey backend (§ 20) on 2026-12-25 (`tests/redis_store.rs`,
   `tests/fabric_redis.rs`, `CLUSTARD_REDIS_TEST=1`).
4. **Stage 4 — exclusive ownership + hardening**: `Ownership::Exclusive`,
   `MsgCtx.epoch`, lease-loss halt path, metrics/observability pass,
   rnkr-rs adoption spike behind a feature branch. The **exclusive-lease
   gate slice landed 2026-12-29**: pre-activation gate with placement
   re-check, owner-side `MsgCtx.epoch` stamping, renewal on the dedicated
   `lease_renew` arm, loss/move-out halt with release, ephemeral exclusion
   (R-PLC-10) — semantics recorded as **[verified 2026-12-29]** in § 10,
   covered by the `exclusive_*` cases across the memory, local-bypass and
   live-Postgres suites. Open in Stage 4: metrics/observability pass,
   rnkr-rs adoption spike.
5. **Stage 5 — replicated backend** (§ 21, **[verified 2026-12-26]**,
   clustard ADR-0001): landed with feature `replicated` + foca
   integration (`topology/replicated/`: `swim.rs` — foca Identity /
   hand-rolled Codec / Runtime + member projection; `seeds.rs` — seed
   list `host:port` with an injectable resolver, self-filter,
   retry-forever join + post-join re-discovery (no single-node switch,
   2026-12-28);
   `service.rs` — the gossip listener on § 6 frames, the dial pool, the
   digest exchange; `state.rs` — the lease replica with LWW merge,
   epoch floors, seq anti-revival, broadcast + digest anti-entropy),
   reserved-target rejection in the transport (the two reserved ids
   ride the gossip service, not the fabric), and the always-running
   suites `tests/replicated_store.rs` (17 tests) +
   `tests/fabric_replicated.rs` (6 tests, drop-in proof). § 21.8 lists
   what shipped. Ships with a 0.x MINOR bump (0.4.0 → 0.5.0: new config
   surface, feature, reserved `b"\x00clustard:"` target namespace).

## 19. Cassandra coordination store

**[verified-in-clustard 2026-12-24]** The second backend (§ 16's
"Stage 3 lands here"): `CassandraStore` (feature `cassandra`, driver
`scylla`) implements the same trait pair over one session; DDL
auto-creates keyspace and tables (`IF NOT EXISTS`), statements live in
the `cassandra.cluster` catalog section of `query/queries.toml`.
Verified live on Apache Cassandra 5.0.9 (`tests/cassandra_store.rs`,
`CLUSTARD_CASSANDRA_TEST=1`, fresh keyspace per test; three-node e2e in
`tests/fabric_cassandra.rs`).

```text
members(node_id text PRIMARY KEY, boot_id text, address text)     -- TTL
leases(target blob PRIMARY KEY, node_id text, boot_id text)       -- TTL
lease_epoch(target blob PRIMARY KEY, epoch bigint)                -- durable
```

The epoch needs its **own no-TTL table**: a lease row vanishes with its
TTL, and re-inserting would restart the lineage at 1 — so the Postgres
"release expires but keeps the row" rule generalizes to "release deletes
the row, never the lineage". The acquire winner bumps the lineage with a
bounded LWT CAS loop (`SELECT`; missing ⇒ `INSERT epoch 1 IF NOT
EXISTS`; present ⇒ `UPDATE SET epoch = e+1 IF epoch = e`).

Verified behaviors (probe + live suite, all findings `[verified]`):

- Liveness is the row TTL (`INSERT … USING TTL ?`, integer **seconds**;
  sub-second TTLs round up, `0` means *never expire* and is never sent).
  Expiry is the coordinator's clock — node clocks never enter the
  protocol (R-MEM-1).
- Cassandra TTLs are **per cell**: a renew must rewrite *every* non-PK
  column in one `UPDATE … USING TTL ? SET …`, or untouched cells expire
  first and split the row (verified: full rewrite outlives the original
  TTL, partial does not).
- Conditional writes (`IF …`) are LWTs; the result carries an
  `[applied]` boolean and a **rejected** LWT additionally returns the
  current values in unspecified column order (verified:
  `[applied], target, boot_id, node_id`) — read them **by name**
  (`column_specs()`), never by position. A rejected guarded `DELETE` of
  an already-expired row may omit value columns entirely.
- `try_acquire`: LWT `INSERT … IF NOT EXISTS USING TTL` ⇒ applied means
  the row was absent (holder change): bump the durable epoch, then
  re-check the holder row at **LOCAL_QUORUM** — the regular-read level
  that intersects a just-committed LWT (a CL ONE read may miss it). A
  bump whose lease is stolen mid-flight **burns** an epoch: harmless,
  monotonicity is all fencing needs. Rejected acquire ⇒ compare the
  returned holder pair by name: ours ⇒ LWT renew (`UPDATE USING TTL SET`
  both cells) and report the current epoch; foreign ⇒ `None`.
- `release_all` sweeps `SELECT target WHERE boot_id = ?` via a secondary
  index, then guarded-deletes each. `CREATE INDEX` returns **before the
  index is queryable** (`IndexNotAvailableException` on reads during the
  build lag) — `connect` probes the index with a bounded retry.
- Index names stay unqualified (CQL rejects a keyspace-qualified
  `CREATE INDEX` name), same convention as the Postgres store's § 14.
- `Consistency::One` via the session's default execution profile
  (trusted-network posture, same rationale as rnkr-rs's Cassandra
  backend); only the post-commit holder re-check overrides to
  LOCAL_QUORUM.

## 20. Redis/Valkey coordination store

**[verified-in-clustard 2026-12-25]** The third backend: `RedisStore`
(feature `redis`, driver `redis` = redis-rs with `ConnectionManager`)
implements the same trait pair over one connection; the check-then-set
transitions run as **Lua scripts** (`EVAL`/`EVALSHA`, auto-reload) and
liveness uses **native key expiry** (`PX` TTLs, `GETEX` renew). Scripts
and scan patterns live in the `redis.cluster.statements` catalog section
of `query/queries.toml`. Verified live on Valkey 8.1
(`tests/redis_store.rs`, `CLUSTARD_REDIS_TEST=1`, fresh db per test;
three-node e2e in `tests/fabric_redis.rs`).

The **keyspace is the numeric db in the URL**
(`redis://host:port/<db>`, absent ⇒ 0) — there is **no key prefix**
(owner ruling 2026-12-25): deployments isolate by db, nothing else on
the server is touched. The layout (`\n`-joined fields, targets lower-hex
because keys are binary-safe but line-oriented values stay parseable):

```text
member:<node_id>    <boot_id>\n<address>   -- PX TTL (liveness)
lease:<target_hex>  <node_id>\n<boot_id>   -- PX TTL (single writer)
epoch:<target_hex>  epoch i64              -- durable (no TTL)
```

The epoch needs its **own no-TTL key** for the same reason Cassandra
needed its own table (§ 19): the lease key vanishes with its TTL and a
re-insert would restart the lineage at 1 — "release deletes the lease,
never the lineage". Unlike Cassandra's bounded LWT loop, all CAS
transitions are **single scripts** the server executes atomically:
`try_acquire` inspects and writes lease **and** epoch in one round-trip
(own live lease ⇒ `PEXPIRE` + report current epoch; lease absent ⇒ bump
lineage prev+1, or 1, and `SET … PX`; foreign live lease ⇒ `-1` ⇒
`Ok(None)`), and `release`/`leave` are guarded `DEL`s (value-equality on
the exact `\n`-joined pair, so a ghost incarnation never deletes its
successor's row).

Verified behaviors (live suite, all findings `[verified]`):

- Liveness is the server's native expiry — keys are **physically gone**
  after their PX deadline, the server's clock is the only clock
  (R-MEM-1). TTLs are milliseconds rounded up, never `0` (the server
  rejects it; same clamp rule as § 19's seconds).
- Two **documented divergences** from the SQL twins follow from physical
  deletion (both pinned by tests, both matching Cassandra's observable
  behavior): an expired lease re-acquired by its *own incarnation*
  **bumps** the epoch (the SQL stores keep the expired row and report
  the old epoch), and a late `renew` finds nothing to revive. The
  lineage stays monotonic either way — all fencing needs.
- `GETEX` extends the native expiry in place (Redis ≥ 6.2 / Valkey).
- Sweeps are `SCAN` (cursor, `COUNT 256`) + `MGET`: a key expiring
  between `SCAN` and the read answers nil and is skipped — that *is*
  store-side expiry observed mid-walk (R-MEM-2). `release_all` sweeps
  `lease:*` and guarded-deletes each row (equality skips foreign rows).
- Catalog mechanics shaped the Lua text: the `render()` guard rejects
  leftover identifier-shaped `{…}` tokens, so the scripts use **no table
  constructors** and interpolate nothing; `GET` appears only behind an
  `EXISTS` guard (nil bulk replies inside `redis.call` avoided outright);
  every script returns a single integer.
- `connect` builds the catalog scripts, opens the `ConnectionManager`
  (transparent reconnects) and validates with `PING`.
- **Standalone server assumed**: the two-key acquire script requires
  `lease:<hex>` and `epoch:<hex>` in the same hash slot, so Redis
  Cluster mode would need hash tags — out of scope (same trusted-
  network posture as § 19's single coordinator set).

## 21. Replicated backend — gossip membership + replicated lease table

**[verified 2026-12-26]** Owner brief 2026-12-26 (implemented the same
day, `tests/replicated_store.rs` + `tests/fabric_replicated.rs`): a
backend in which every node keeps
an **in-memory** replica of the cluster topology *and* the target lease
table, converging through gossip rounds with a subset of peers; seed set
provided or discovered at startup, Kubernetes-friendly. Implemented as
`ReplicatedStore` (feature `replicated`) implementing the same trait pair
(`MembershipStore` + `LeaseStore`) the store backends implement (§ 5) —
the poll loop, `ClusterView`, placement, activation and delivery are
untouched, because the seam is the trait pair, not the store. SWIM engine:
**foca**, per clustard ADR-0001 (`docs/adr/`, survey of
replicated-cache/state crates there: chitchat rejected for
transport/KV-model/dependency reasons; pubsub gossip and document CRDTs
are the wrong layer).

### 21.1 Guarantees and deviations (the deal, stated up front)

The store backends get their strength from *one authoritative clock and
one CAS point*. The replicated backend deliberately removes the external
store and with it both — it trades coordination strength for
infrastructure-free deployment:

| invariant | store backends (§ 14/§ 19/§ 20) | replicated backend |
|---|---|---|
| liveness (R-MEM-1/2) | store-side TTL, store clock | **SWIM failure detector** (probes + indirect probes + suspicion); no clock authority — accepted deviation |
| view identity (R-MEM-3/4) | content hash of sorted rows | **preserved** — projection (§ 21.2) feeds the same `ClusterView` |
| lease CAS (R-LSE-1) | single conditional store write | **placement-gated grant** + LWW convergence (§ 21.3): single writer *eventually*; double-grant window ≈ divergence/convergence time while views disagree — `Ownership::Exclusive` is *advisory* under partition; strict fencing ⇒ a store backend |
| epoch lineage (R-LSE-3/5) | durable row/key outlives the lease | in-replica floor map, gossiped (§ 21.3): survives rolling restarts, **not** a full-cluster outage (restart at 1 — accepted, non-persistence is the point) |
| leave (R-MEM-5) | DELETE row | graceful Down broadcast + lease tombstones |
| crash detection latency | membership TTL (3 s default) | SWIM window (config, same order; O(log N) rounds) |
| transport (R-TRN-1..5) | n/a | **preserved** — same codec, handshake, caps on the gossip port (§ 21.4) |

Consequence for callers: with `ReplicatedStore`, `Store` errors become
`Unreachable`/`NoView` shapes only around bootstrap; steady-state lease
ops never block on the network (they read/write local state — a
performance property worth having, not a correctness one).

### 21.2 Membership plane — SWIM (foca)

- foca runs as a **state machine owned by one gossip task** per node
  (foca's API is `&mut self`; commands arrive over an `mpsc`, events go
  out via the `Runtime`). No tokio requirement inside foca; the Runtime
  maps its `Timer` events to tokio time — deterministic under
  `start_paused` like `MemoryStore` (§ 5 precedent).
- `Identity` = `(node_id, boot_id)`; the payload carries
  `{boot_id, fabric_addr, gossip_addr}`. A restart is a **new identity**
  (SWIM's monotonic incarnation counter must not be asked to order two
  processes that share a name but share nothing else — § 2's boot-id
  doctrine; the old identity dies by the failure detector naturally).
- **Projection** foca-members → `Vec<Member>`: live = `Alive ∪ Suspect`
  (SWIM suspects are refutable; treating them dead immediately would
  forfeit the point of indirect probes). One row per `node_id`: during a
  restart overlap the newer identity wins — "newer" is by membership
  arrival at this node (no UUID ordering exists; the SWIM state machine's
  view of which identity is live is the arbiter). `members()` serves this
  projection; `heartbeat(me, ttl)` is effectively a no-op (self is always
  alive in foca; payload refresh only) — signature parity, documented
  semantics; `leave(me)` = foca graceful leave (Down broadcast).
- The poll loop keeps running unchanged: heartbeat is cheap, `members()`
  is a local read, view swap on content-hash change is the same code.

**[verified 2026-12-26]** Implementation notes and deviations:

- Boot ids are generated **UUIDv7** — crate-wide since this change
  (`NodeIdentity::new`; the v4 of the rnkr-rs port was switched here):
  the projection needs a deterministic "newest wins" tie-break, and a
  time-ordered UUID gives byte-comparable recency. One row per
  `node_id`: greatest `boot_id` among live identities wins, `Down`
  identities are excluded, self is always included.
- foca's `Notification::Defunct` fires on self-leave too; a
  self-initiated leave sets a `leaving` flag so the projection reports
  `Error::LeftCluster` (new store error) instead of logging an ERROR.
- After `leave_cluster()` foca hands the Down broadcast to per-send
  tasks; a process exit would kill them mid-write (measured: a stale
  view at peers lasting ~16 pings). The swim loop therefore sleeps a
  **flush window** (250 ms) after `leave_cluster` and acks;
  `MembershipStore::leave` awaits that ack (2 s budget, timeout is
  benign — leave still returns `Ok`). Leave events queue after
  `release_all`'s broadcasts, so the single drain covers tombstones
  and the Down announcement together.

### 21.3 State plane — the lease table replica

Table `TargetId → Entry { node_id, boot_id, epoch, tombstone, local_expiry }`
plus `epoch_floor: TargetId → Epoch` (max epoch ever seen for the target).

- **Grant authority = placement, not CAS.** `try_acquire(target, me, ttl)`
  proceeds only if `view.owner(target) == self` (else `Ok(None)` —
  the same visible outcome as a contended store CAS from the loser's
  side, obtained for free). The HRW owner is the *only* node that grants
  or bumps the target's epoch, so epochs stay monotonic *per view
  consensus*; holder change ⇒ `epoch_floor + 1`, self-renewal keeps the
  epoch (R-LSE-2/3 semantics preserved within the consensus).
- **Soft-state TTL, clock-free on the wire.** Entries carry *remaining*
  TTL at send time; a receiver sets `local_expiry = recv_local +
  remaining` and the budget decays with local elapsed time. The holder
  re-gossips its held leases every renew interval with a full fresh TTL
  (R-LSE-4's batched renew becomes "renew = re-broadcast"). No absolute
  node timestamps on the wire — skew enters only as transit-time slack
  (bounded by gossip intervals); a partition longer than the lease TTL
  expires the lease everywhere, which is the correct outcome.
- **Dissemination, two mechanisms** (both on the gossip port, § 21.4):
  *push* — every local write (acquire/renew/release/tombstone) enters the
  foca `BroadcastHandler` queue and rides probes/indirect probes
  (infection-style, reliable enough at fanout ≥ 3); *pull* — periodic
  anti-entropy and **join catch-up** (R-SED-4): Ask with a digest =
  content hash over the sorted lease rows (same length-prefixed
  xxh64 pattern as § 4, own pinned seed constant, distinct from the
  placement seed), Answer carries the rows the requester is missing or
  holds stale.
- **LWW merge** of entries: higher `epoch` wins; equal epoch (concurrent
  same-target grants under divergence — the § 21.1 window) breaks on
  tombstone-beats-grant, then lexicographic `boot_id`; every merge keeps
  `epoch_floor = max`. A node whose entry is outvoted and which *thought*
  it held the lease learns via the next local `renew` (returns the subset
  still held — R-LSE-4) and halts (§ 10's unload path). So convergence is
  not just table-level: it drives the existing halt-unload machinery.
- `release`/`release_all` write tombstones (epoch preserved) + broadcast;
  tombstones GC after their TTL; the **floor map never GCs below what is
  gossiped** — lineage monotonicity is a memory-of-any-survivor property
  (§ 21.1 table).
- Ephemeral targets: unchanged — still never leased (R-PLC-10), they never
  enter this table.

**[verified 2026-12-26]** Implementation notes and deviations:

- The merge comparison is `(epoch desc, tombstone-beats-live, boot_id
  bytes)`, **plus a fourth arm**: same holder and same epoch, both live
  ⇒ take the incoming row's expiry only if its `seq` is greater. `seq`
  is a per-row issuance counter (u64, bumped by every local stamp:
  acquire/renew/release) that rides the wire. Without it, foca's cached
  custom-broadcast re-forwarding (the same bytes re-sent with fixed
  remaining-TTL for the broadcast's lifetime) re-extended expired rows
  forever — a lease could never die while any peer still cached its
  last broadcast. Equal-seq re-delivery is now a no-op.
- Epoch bump rule on grant: `floor + 1` **unless** the current row is
  already mine (same name + boot id, live) — a self re-acquire keeps
  the epoch and just re-stamps, matching the store backends'
  idempotent-acquire semantics.
- Tombstone GC does not delete the row: it collapses to a `Gone` kind
  carrying the max epoch ever observed (the floor lives in the row, not
  a separate map). Lineage monotonicity is then a
  memory-of-any-survivor property as per § 21.1.
- Digest: xxHash64 with seed `0x434C5354 + 1` (distinct from the
  placement seed) over the **full sorted rows including remaining-ms**,
  so replicas almost always "differ" between ticks — that is fine, the
  merge is idempotent and seq-guarded; only rows the merge actually
  changed are re-broadcast (infection without storm).
- Pull anti-entropy picks one random peer per tick (Ask to the reserved
  digest target, § 21.4); a late joiner converges through the same path
  (R-SED-4, tested by the trio suites starting lease-first-then-join).

### 21.4 Transport — the gossip port

Owner preference (2026-12-26, **waivable**): gossip conversations use the
existing framed tell/ask/answer protocol. Kept as designed, because it is
nearly free:

- A **second TCP listener** (`gossip_addr`) on the same § 6 frame grammar
  and § 8 `Hello` handshake, its own accept loop and connection pool —
  firewall/NetworkPolicy isolation and independent backpressure
  (SWIM probes never queue behind 1 MiB payloads). The § 6 framing and
  § 8 `Hello` are reused (codec primitives, own accept loop — see the
  dispatch note below); a UDP carrier later is a seam swap, not a
  redesign (clustard ADR-0001 open question).
- Conversations are ordinary frames to **reserved system targets**:
  `b"\x00clustard:swim"` (foca messages; `Tell` + connection `Ack`) and
  `b"\x00clustard:state"` (lease digests/deltas; `Ask` → `Answer`).
  Apps must not use the `b"\x00clustard:"` prefix (same reservation
  posture as the ephemeral shape, § 3.1).
- **[verified 2026-12-26]** Dispatch reality: the gossip service runs its
  **own accept loop** on `gossip_addr` (`service.rs`), reusing the § 6
  frame codec primitives — not a second `Transport` instance, because
  gossip frames must never reach the Router's ownership check and
  activation path at all. On the **fabric** port, a frame whose target
  carries the reserved prefix is rejected with `Nack(Unsupported)`:
  the two reserved ids are gossip-plane-only. Digest `Answer`s are
  correlated per pooled connection by the gossip client (connection-
  local pending-ask map).
- Handshake on the gossip port: a well-formed `Hello` from an *unknown*
  name is accepted (join bootstrap — SWIM itself validates membership);
  known name with mismatched boot id logs and serves (§ 8 default, Q3).
  `Hello` carries both addresses — the fabric addr rides in the identity
  for routing, the gossip addr stays in the swarm identity.
- foca `Runtime::send(member, bytes)` dials lazily from the identity
  payload's `gossip_addr`; connections to departed members close on the
  projection change like fabric conns (R-MEM-6). `send_to` is
  synchronous by foca's contract, so each send spawns a write task over
  the pooled connection (one connection per peer).

### 21.5 Seeds and bootstrap (Kubernetes-friendly)

Owner ruling 2026-12-26 (narrows the first draft): seeds are an **explicit
list of `host:port` addresses of the dedicated gossip listener** (§ 21.4)
— no seed abstraction beyond the list, and the `kube`-API source of the
first draft is dropped (headless-Service DNS below covers the in-cluster
case within the address-list model).

- **Config / CLI**: `seeds: Vec<String>`, each entry `host:port`. Example
  CLIs expose both spellings (clap): repeated `--seed host:port` and CSV
  `--seeds host:port,host:port`. The port is always the peer's **gossip**
  listener port, never the fabric port.
- **Host forms**: DNS name or IPv4 literal; IPv6 literals supported in
  the bracketed `[addr]:port` form. One resolver path —
  `std::net::ToSocketAddrs` on `spawn_blocking` (no new dependency) —
  handles all three and returns IPv4 and IPv6 addresses alike (A and
  AAAA). A hostname may resolve to several addresses; every resolved
  `SocketAddr` is an individual seed candidate.
- **Role — onboarding only**: seeds exist to make the **first**
  connection (cold start) or the **re-connect** after the node has
  become fully isolated, i.e. to obtain the initial cluster view. Once
  joined, SWIM's own membership drives every connection; the seed list
  is dormant.
- **Lifecycle**:
  - *Joining* (no peers): resolve names, attempt candidates with
    backoff; **unreachable seeds are retried forever** (every attempt
    re-resolves, so a headless-Service record set filling up as peers
    start is picked up without extra machinery). First successful gossip
    conversation = joined.
  - *Joined*: **seed discovery suspended.**
  - *Re-joining*: if the node loses connectivity to **every** other
    member (projection shrinks to self-only), seed discovery **resumes**
    — the self-heal path for full isolation and full-cluster restart.
- **Self in the list**: a node may list itself; entries that resolve to
  the node's **own gossip address** are dropped per round (the answer
  set is re-resolved, the list is not edited once at startup), and the
  all-self case is logged. The filter is **exact IP:port equality**
  plus one conservative fallback: a same-port match where **either side
  is the unspecified address** (`0.0.0.0`/`::` bind, or a seed spelled
  `0.0.0.0:port`). Loopback is **not** a same-host token (owner ruling
  2026-12-28): a loopback bind must not swallow the peer A records of a
  multi-address seed name, and every resolved address is an individual
  candidate. A bind to the unspecified address is surfaced in the swarm
  identity as the **fabric host with the gossip port** — the only
  address peers can dial, and the value a headless-Service self record
  can match exactly.
- **No single-node mode switch**: an empty, self-only or unresolvable
  answer set is **not** a terminal decision (supersedes the first
  draft's "Stub fallback decided once at startup" — owner ruling
  2026-12-28; the implementation always ran the replicated path, and
  the loop always re-resolved). The join loop keeps polling — a
  headless Service whose record set holds only self (or nothing) at
  startup **may gain the peers' records later**, and a switch to
  single-node semantics would preclude joining without a restart — and
  the gossip listener stays open, so a peer that knows this node's
  address can onboard it at any time (both directions converge). While
  alone the projection is naturally self-only with epoch-1 grants (the
  R-SNG-1 *behavior*, not a mode); after discovery has started the node
  likewise never swaps lease semantics mid-session — a gossip singleton
  is the only posture, from startup through isolation.
- **Kubernetes headless Service — compatible (investigated 2026-12-26,
  k8s docs)**: the in-cluster seed is one flag,
  `--seed <svc>.<ns>.svc.cluster.local:7946`.
  - A lookup of the headless Service name returns **all** selected pods'
    IPs: "Unlike normal Services, this resolves to the set of IPs of all
    of the Pods selected by the Service. Clients are expected to consume
    the set or else use standard round-robin selection from the set"
    (kubernetes.io, *DNS for Services and Pods*). There is no
    "resolve *any one* node" query — and none is needed: SWIM joins
    through any single reachable candidate; the rest of the set is free
    redundancy.
  - Records cover **ready** pods only unless the Service sets
    `publishNotReadyAddresses: true` — recommended for the gossip
    Service so the record set does not wait on application readiness.
    The documented negative-DNS-caching lag for freshly started pods
    (CoreDNS caches NXDOMAIN ~30 s; k8s *StatefulSet — Stable Network
    ID*) is absorbed by the retry-forever join loop.
  - **Self identification**: self appears in the record set once ready
    (or always, with `publishNotReadyAddresses`); the node compares each
    resolved address against its own gossip address — exact IP:port
    equality (plus the unspecified-bind fallback above), no name parsing
    needed. The StatefulSet per-pod names (`web-<n>.<svc>.<ns>.svc`,
    and `POD_NAME` is known locally) are an alternative spelling the IP
    comparison already covers. A record set that starts self-only (the
    first pod, before its peers are scheduled) keeps being re-resolved
    until it grows — see "No single-node mode switch" above.
  - Residual caveat: with NAT/port-mapping (dev docker-compose bridged
    networking), a resolved self address may not textually equal the
    advertise address; the self-filter then simply doesn't fire and the
    node dials itself once per round — SWIM tolerates it (its own probe
    addressed to its own identity), and multi-process dev setups
    (`127.0.0.1:7901/…`) match exactly anyway.

Join convergence: SWIM membership plus the § 21.3 digest pull hands the
whole lease table to the newcomer. Partition: each side converges to its
own subset view (SWIM's indirect probes reduce false positives); the
fabric's ordinary NACK-retry loop (§ 7) absorbs misroutes during
divergence, and the § 21.1 lease caveats apply; on heal, identities and
entries LWW-merge.

### 21.6 Configuration (`ReplicatedConfig`, joins the § 12 table)

**[verified 2026-12-26]** Fields and defaults are the shipped
`core::config::ReplicatedConfig`.

| Tunable | Default |
|---|---|
| gossip_addr | **required** with `ReplicatedStore` (`host:port`; `:0` resolves like the fabric listener); also the identity advertised to peers, so it must be peer-reachable — there is no separate broadcast address |
| swim_interval | 1 s (foca `probe_period`; foca's `probe_rtt` derived at a third of it) |
| swim_indirect_probes | 3 (foca `num_indirect_probes`) |
| swim_suspicion_timeout | 4 s (foca `suspect_to_down_after`); **this is the membership TTL** — `membership_ttl()` returns it, the poll loop's TTL display mirrors it |
| anti_entropy_interval | 1 s (state digest round + peer-refresh tick that re-resolves seed names) |
| seeds | list of `host:port`; whole multi-A answer sets are candidates; empty/self-only ⇒ keep polling, discoverable — no single-node switch (§ 21.5) |
| seed retry backoff | initial 500 ms, cap 30 s; retried forever while joining / re-joining |

There is no `lease_ttl` in this struct — the replicated backend reuses
`Config::lease_ttl`; the poll loop drives renewal identically across
backends. No gossip connect timeout tunable: dial failures surface
immediately (refused/reset) and the backoff above covers retries.

Validation (`ReplicatedConfig::validate`): all durations positive;
suspicion timeout ≥ 2 × `swim_interval` (one lost probe must not
suspect); backoff cap ≥ start; gossip_addr ≠ the fabric advertise_addr
(same host different port is fine, same socket is a `Config` error).

### 21.7 Crate layout and dependencies

**[verified 2026-12-26]** Feature `replicated` (default-on); dependency
`foca` with `default-features = false, features = ["std"]` (the
hand-rolled `Codec` keeps serde out of the tree; foca's own required deps
are `bytes` + `rand`, which move `rand` from dev-only to an optional
normal dependency pulled in by the feature).

```text
    topology/replicated/    # ReplicatedStore (feature replicated, § 21)
      mod.rs        # MembershipStore + LeaseStore impls, swarm/service spawn
      swim.rs       # foca Identity/Runtime impls + hand-rolled foca Codec,
                    # swim loop, member projection
      service.rs    # gossip listener (§ 6 frames), dial pool, digest exchange
      state.rs      # lease replica: LWW merge, epoch floors, seq, digests
      seeds.rs      # seed list (host:port), resolver seam, self-filter
    serialization/replicated.rs  # wire codec for lease rows + digest messages
```

### 21.8 Tests (always-running — no external service exists to gate on)

**[verified 2026-12-26]** Shipped suites, both always-running (no env
gate), tokio `start_paused` with real loopback TCP:

- `tests/replicated_store.rs` (17 tests): single-node seedless startup;
  join via seed with view convergence; join retries until the seed
  comes up (retry-forever, R-SED-2); self-only seed list binds alone,
  and the same node joins later once the seed answer set gains a
  peer (no single-node switch) or is onboarded by a peer that knows its
  address; a multi-A seed name announces every candidate (dead first,
  live later — R-SED-1/5);
  `gossip_addr` = fabric address rejected; acquire/renew/release lineage
  single-node (epoch 1, release keeps the row); renew revives an
  expired-but-unstolen lease; placement gate refuses non-owner grants;
  live lease propagates and survives the owner's exit (crash → Down →
  survivor re-grants at bumped epoch); release tombstone reaches peers;
  **lease lineage survives gossip retransmission** (the seq
  anti-revival guard); graceful leave removes the member everywhere;
  `release_all` clears only the caller's rows; heartbeat is a no-op
  views ignore.
- `tests/fabric_replicated.rs` (6 tests): the drop-in proof — three
  memory-free nodes (gossip only, no external store) over loopback TCP
  run the `fabric_memory` scenarios: named ping, ephemeral ping,
  roundrobin, all scenario ids placed, departed-node reroute after
  leave, stale-view `Nack(NotOwner)` → refresh → retry.
- Ports: an atomic counter from 21000 for fabric ports and `:0` binds
  read back via `gossip_addr()` (kernel-reused `:0` probes proved racy
  under parallel tests).
- Partition handle-gating (first draft) was subsumed: the crash
  (socket death → suspicion) and graceful-leave paths above cover both
  failure shapes the `Crashable` pattern exercised for memory.
- Seed mechanics (self-filter, empty/self-only fallback, retry-forever,
  suspend-after-join) are covered through the public seam above rather
  than unit-testing the resolver (the resolver itself is not a test
  subject).

## 22. References

- Kubernetes seed-model sources (§ 21.5, consulted 2026-12-26):
  *DNS for Services and Pods* — headless Services resolve to the set of
  IPs of all selected pods; records require readiness unless
  `publishNotReadyAddresses: true`
  (<https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/>);
  *StatefulSets — Stable Network ID* — per-pod DNS
  `$(podname).$(governing service domain)`, negative-caching caveat for
  fresh pods (<https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/>).
- Parent ADR: `../../rnkr-rs/docs/adr/0001-cluster-architecture.md`
  (D1/D2-c/D4 + refinements, Q1–Q5).
- Port sources: `../../rnkr-rs/rnkr-cluster/src/`
  (`identity.rs`, `store.rs`, `stub.rs`, `view.rs`, `locator.rs`,
  `postgres_store.rs`), `../../rnkr-rs/query/queries.toml`
  (`postgres.cluster`), `../../rnkr-rs/rnkr-frontend/src/proxy.rs`
  (the hop-guard pattern being replaced).
- Verified-semantics record: `../../rnkr-rs/DESIGN.md` § "rnkr-cluster —
  Cluster membership & leases".
- Requirements: `docs/REQUIREMENTS.md`.
