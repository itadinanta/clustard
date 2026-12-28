# ping — spike design

> **Historical record (2026-12-23 spike).** The harness has since grown
> the `redis` and `replicated` backends (incl. cross-process `--name` /
> `--seed` runs, `docs/QuickStart.md` § 3); the backend lists below name
> the spike-era set, and several "not validated" gaps below are covered
> by the later `tests/fabric_*`, `tests/memory_store.rs` and
> `tests/replicated_store.rs` suites. Current flag surface: `--help`.

How the spike (see `SPECIFICATION.md`) maps onto clustard's design, and
what building it discovered. Canonical semantics stay in `docs/DESIGN.md`;
deviations surfaced here are recorded there too where they change the
design.

## Wiring

Single-node (`--backend stub`, the default):

```text
ClusterNode::builder()
    .identity(NodeIdentity::new("ping-node-1"))   // § 2 name + fresh boot id
    .advertise_addr("loopback")                   // unused by the loopback carrier
    .stores(StubStore, StubStore)                 // § 5 single-node pair (one Arc, both traits)
    .factory(PingFactory)                         // § 9.1 create-or-refuse
    .loopback_transport()                         // § 8 seam: in-process duplex, no listener
    .config(Config { ask_timeout, activation_timeout, .. })
    .start()
```

Multi-node (`--backend memory|postgresql|cassandra --nodes N`), one node
built this way per index, sequentially, in `cluster.rs`:

```text
ClusterNode::builder()
    .identity(NodeIdentity::new("ping-node-{i}"))
    .advertise_addr("127.0.0.1:{port}")           // reserved :0 port = the TCP peer listener
    .stores(BackendStore, BackendStore)           // shared store; same addr stamped in the row
    .factory(PingFactory)                         // one per node
    .config(..)                                   // real TCP transport (builder default)
    .start()
```

The reserved loopback port goes to **both** the store constructor (so the
membership row carries a dialable address — `heartbeat` carries none) and
`.advertise_addr()` (the address the node binds its TCP listener on): the
`tests/fabric_*.rs` startup pattern. `cluster.rs` starts the nodes, then
waits until every view holds every member before traffic begins.

- **Listener = `Target`.** `PingListener` answers the `ask` trait method:
  `b"ping"` → `Ok(b"pong")`, anything else `Err(diagnostic bytes)`. The
  node's registry (DESIGN § 9.1) gives it the bounded mailbox and the
  single-writer task; activation happens on the first routed ask, through
  `PingFactory::activate`. Each node has its own identical factory, so a
  `pingeeX` activates on whichever node its HRW placement lands on.
- **Factory refusal.** Only the exact shape `pingee{i}`, `i < N`, activates —
  the DESIGN § 3.1 discipline that foreign-shaped ids (stale/spoofed
  ephemeral ids, junk) get `None` → `Nack(NotAccepted)`.
- **Pingers = named ids (default) or ephemeral handles + `ask_with`.**
  Named mode builds `pinger0`…`pinger{M-1}` and places each on the node
  whose view owns it: `host_of(nodes, pingerX)` runs the same test
  `Client::check_hosted` applies to domain-id `from` parties (R-ID-4) —
  the ephemeral path short-circuits it via the ephemeral registry, so
  named mode is what exercises the *view-placement* branch and the reply
  routing back to a placed domain id. On a multi-node cluster the
  `pingerX` ids shard across the nodes by HRW and each pinger sends from
  its owning node. Pingers are send-only: `Answer` frames correlate in
  the pending-ask table and bypass the registry's dispatch/activation
  path, so no `pingerX` target is activated and the factory refuses the
  shape. Ephemeral mode (`--ephemeral`) is the original path: one
  `node.allocate()` per pinger (round-robin over the nodes), held (RAII)
  across the run. Either way every ping is
  `client.ask_with(&from, pingeeX, b"ping").timeout(d)`; the pending-ask
  table on the sending node correlates the `(from, msg_id)` round trip;
  latency is `Instant` before/after the await.
- **Loopback transport (stub only).** `LoopbackTransport` implements the
  crate-internal `Transport` seam: `dial` returns one end of a
  `tokio::io::duplex` pair and hands the other end to the node's own accept
  queue. The node dials itself through the ordinary `PeerPool` path, so
  every ping/pong runs the real handshake (`Hello`), the frame codec
  (encode → bounded writer queue → stream → reader → decode), the § 7
  receive-path ownership check, and the routed `Answer` — in process. This
  is the § 8 seam's first non-TCP carrier; delivery semantics are
  untouched. Multi-node backends drop this carrier for the builder's real
  TCP transport.
- **Stores.** Stub: `members()` = self after the first heartbeat → the
  one-row view places every target here (R-SNG-1: HRW over one member is
  always self, so all traffic is local by placement, not by a special
  case). `memory`/`postgresql`/`cassandra`: the shared store rows give a
  multi-row view, so `members()` lists all N nodes and HRW shards the
  `pingeeX`/`pingerX` ids across them; cross-node pings then traverse the
  real TCP carrier. The live backends auto-create a fresh schema/keyspace
  per run and drop it at teardown.

## What the spike exercises (all DESIGN `[proposed]`)

§ 3.1 ephemeral allocation (random-start nonce probe, RAII unregister —
`--ephemeral`) and named domain ids as `from` parties with no allocation
(named mode) · § 4 HRW owner over the one-row view (stub) and the
multi-row view sharding targets across N nodes (memory/postgresql/
cassandra) · § 6 codec over a live stream (`Hello`/`Ask`/`Ack`-free ask/
`Answer`) over both the loopback carrier and real TCP · § 7 send path
(pre-flight `owner(from) == self` — both branches: the ephemeral-registry
fast path and the view-placement branch for named `from` ids — pending
correlation, timeout) + receive path (ownership check, activation,
answer routing back to `from`, including a domain-id `from`, and across a
real node boundary) · § 8 handshake over the seam (loopback and TCP) ·
§ 9.1 activation single-flight + per-target mailbox · § 11 start (first
heartbeat, first view, poll loop, N-node formation wait) and graceful
shutdown · § 12 config validation.

## Deviations & discoveries (also recorded in `docs/DESIGN.md`)

1. **`Error::Remote(String)`** (owner-approved 2026-12-22): § 13 had no
   variant for a remote handler `Err` (`Answer(status=Error)` +
   diagnostic bytes). `ask` surfaces `Remote(diagnostic)`.
2. **`Error.Config(String)`**: § 13/§ 12 validate at construction but the
   enum had no variant for validation / builder-precondition failure.
3. **Ack/Nack correlation by `msg_id` alone**: § 6 keys pending asks by
   `(from, msg_id)`, but `Ack`/`Nack` carry only `msg_id`; since ids are
   unique per node incarnation (§ 6), the pending table is keyed by
   `msg_id` with the `from` id stored in the entry for the validation.
4. **Unknown `msg_type` drops the connection**: § 6 says "Nack, connection
   kept", but without a body-length header an unknown type cannot be
   framed past — the reader Nacks `NotAccepted` and closes. (Keeping the
   connection would require a body-length prefix in v2's header.)
5. **Builder knob `loopback_transport()`**: the transport choice is a
   node-construction input; default stays TCP (`TcpTransport::bind`).
6. **Self-routing is configurable**: `Config::local_bypass` (default
   `true`) delivers self-owned traffic straight to the registry,
   skipping encode and the pool — the fastest path. `--no-local-bypass`
   (or `local_bypass = false`) restores uniform wire self-routing,
   which keeps the loopback carrier a full codec exercise. With the
   bypass on, self-traffic only exercises the codec when a reply or a
   peer message crosses a real connection.

## Performance anatomy

`LATENCY.md` — per-hop breakdown of the ask round trip (sequence
diagrams), the measured latency findings (post-activation speedup,
burst quantization at `view_refresh_backoff`) and the ranked suspect
list. Discovery notes land there as the investigation proceeds.

## Not validated by this spike

Boot-id policy under a real mismatch (peers handshake over TCP but never
with conflicting identities), churn/view changes mid-run, cross-process
nodes (all nodes share one process, even over TCP), lease-gated
`Exclusive` ownership, activation concurrency caps, retry-under-NACK
convergence (needs a misrouting peer), keepalive. The TCP carrier and the
Postgres/Cassandra stores now run here, but only for the happy path of a
static, fully-formed cluster.
