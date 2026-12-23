# ping — spike design

How the spike (see `SPECIFICATION.md`) maps onto clustard's design, and
what building it discovered. Canonical semantics stay in `docs/DESIGN.md`;
deviations surfaced here are recorded there too where they change the
design.

## Wiring

```text
ClusterNode::builder()
    .identity(NodeIdentity::new("ping-node"))     // § 2 name + fresh boot id
    .advertise_addr("loopback")                   // unused by the loopback carrier
    .stores(StubStore, StubStore)                 // § 5 single-node pair (one Arc, both traits)
    .factory(PingFactory)                         // § 9.1 create-or-refuse
    .loopback_transport()                         // § 8 seam: in-process duplex, no listener
    .config(Config { ask_timeout, activation_timeout, .. })
    .start()
```

- **Listener = `Target`.** `PingListener` answers the `ask` trait method:
  `b"ping"` → `Ok(b"pong")`, anything else `Err(diagnostic bytes)`. The
  node's registry (DESIGN § 9.1) gives it the bounded mailbox and the
  single-writer task; activation happens on the first routed ask, through
  `PingFactory::activate`.
- **Factory refusal.** Only the exact shape `ping{i}`, `i < N`, activates —
  the DESIGN § 3.1 discipline that foreign-shaped ids (stale/spoofed
  ephemeral ids, junk) get `None` → `Nack(NotAccepted)`.
- **Pingers = named ids (default) or ephemeral handles + `ask_with`.**
  Named mode builds `pinger0`…`pinger{M-1}` and claims them by placement:
  the startup filter `view.owner(pingerX) == self` is the same test
  `Client::check_hosted` applies to domain-id `from` parties (R-ID-4) —
  the ephemeral path short-circuits it via the ephemeral registry, so
  named mode is what exercises the *view-placement* branch and the reply
  routing back to a placed domain id. Pingers are send-only: `Response`
  frames correlate in the pending-ask table and bypass the registry's
  dispatch/activation path, so no `pingerX` target is activated and the
  factory refuses the shape. Ephemeral mode (`--ephemeral`) is the
  original path: one `node.allocate()` per pinger, held (RAII) across the
  run. Either way every ping is
  `client.ask_with(&from, pingX, b"ping").timeout(d)`; the pending-ask
  table on this node correlates the `(from, msg_id)` round trip; latency
  is `Instant` before/after the await.
- **Loopback transport.** `LoopbackTransport` implements the crate-internal
  `Transport` seam: `dial` returns one end of a `tokio::io::duplex` pair
  and hands the other end to the node's own accept queue. The node dials
  itself through the ordinary `PeerPool` path, so every ping/pong runs the
  real handshake (`Hello`), the frame codec (encode → bounded writer queue
  → stream → reader → decode), the § 7 receive-path ownership check, and
  the routed `Response` — in process. This is the § 8 seam's first
  non-TCP carrier; delivery semantics are untouched.
- **StubStore.** `members()` = self after the first heartbeat → the one-row
  view places every target here (R-SNG-1: HRW over one member is always
  self, so all traffic is local by placement, not by a special case).

## What the spike exercises (all DESIGN `[proposed]`)

§ 3.1 ephemeral allocation (random-start nonce probe, RAII unregister —
`--ephemeral`) and named domain ids as `from` parties with no allocation
(named mode) · § 4 HRW owner over the one-row view · § 6 codec over a live
stream (`Hello`/`Ask`/`Ack`-free ask/`Response`) · § 7 send path
(pre-flight `owner(from) == self` — both branches: the ephemeral-registry
fast path and the view-placement branch for named `from` ids — pending
correlation, timeout) + receive path (ownership check, activation,
response routing back to `from`, including a domain-id `from`) · § 8
handshake over the seam · § 9.1 activation single-flight + per-target
mailbox · § 11 start (first heartbeat, first view, poll loop) and graceful
shutdown · § 12 config validation.

## Deviations & discoveries (also recorded in `docs/DESIGN.md`)

1. **`Error::Remote(String)`** (owner-approved 2026-12-22): § 13 had no
   variant for a remote handler `Err` (`Response(status=Error)` +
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

TCP carrier, distinct-node handshakes and boot-id policy under real
mismatch, churn/view changes mid-run, lease-gated `Exclusive` ownership,
activation concurrency caps, retry-under-NACK convergence (needs a
misrouting peer), keepalive, Postgres store.
