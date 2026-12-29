# Clustard

[![crates.io](https://img.shields.io/crates/v/clustard.svg)](https://crates.io/crates/clustard)
[![docs.rs](https://img.shields.io/docsrs/clustard)](https://docs.rs/clustard)
[![License](https://img.shields.io/crates/l/clustard.svg)](LICENSE)

A Rust library for running an application as a shardable cluster of single-writer actors:
every target id is deterministically placed on one live node, messages
route to their owner, and liveness/ownership are decided by a
coordination store (or a gossip plane).

Provides membership + rendezvous (HRW) placement + store-backed leases, with a
generic **ask/tell** binary message layer on top.

Status: **0.x, unstable**. The coordination core and the ask/tell fabric
are implemented and tested (see `docs/DESIGN.md` § 18 for the staged
plan); breaking changes bump the MINOR version, per the 0.x convention.

## Quick start

No database, two terminals, a real two-process cluster:

```console
$ cargo run --example benchmark -- ping --backend replicated --nodes 1 --name alpha -k 100 --ephemeral
node alpha-1 gossip at 127.0.0.1:41237   # read the port off stdout
$ cargo run --example benchmark -- ping --backend replicated --nodes 1 --name beta --seed 127.0.0.1:41237 -k 50 --ephemeral
```

[`docs/QuickStart.md`](docs/QuickStart.md) walks through the `benchmark`
example: single node, in-process N-node clusters over every backend, the
cross-process replicated swarm above, and the `roundrobin` tell ring —
with pointers into the example source for cluster create/join, ask/reply
and tell.

## Documentation map

| File | Contents |
| --- | --- |
| [`docs/DESIGN.md`](docs/DESIGN.md) | **Canonical** record of semantics — every section marked `[verified]` or `[proposed]`. The source of truth over the implementation and over your inference. |
| [`docs/REQUIREMENTS.md`](docs/REQUIREMENTS.md) | Requirement ids (R-…) and the open questions (Q-…). |
| [`docs/adr/`](docs/adr/) | Architecture decision records (e.g. the SWIM engine choice). |
| [`docs/QuickStart.md`](docs/QuickStart.md) | Running the `benchmark` example end to end. |
| [`examples/benchmark/SPECIFICATION.md`](examples/benchmark/SPECIFICATION.md) | The ping spike spec the fabric was validated against. |
| rustdoc | [`https://docs.rs/clustard`](https://docs.rs/clustard) — API docs, starting at the crate root (`cargo doc --open` locally). |

## What you get

- **Membership with store-side liveness**: nodes heartbeat into a
  membership table with a TTL evaluated on the *store's* clock; node
  clocks never enter the protocol. The cluster view is a locally
  computed content hash of the sorted live rows — no generation counter,
  so TTL expiry changes the set without any write.
- **Deterministic placement**: rendezvous (HRW) hashing —
  `argmax hash(member_name ‖ target)` over the live view, xxHash64 with
  an explicit fixed seed pinned by golden vectors. A target's owner is
  computable by every node from the same view; the HRW subset property
  keeps minimal movement under churn.
- **Store-backed leases**: single-statement CAS acquire, batched renew,
  release that expires but keeps the row so the epoch lineage stays
  monotonic. The lease epoch is the only ordered token; holder identity
  is the `(name, boot_id)` pair.
- **Ask/tell messaging over a framed binary TCP protocol**: messages
  flow `from` → `target` as arbitrary byte payloads; ask's answer is
  routed back to the sender's own target id by ordinary placement.
  Delivery is at-least-once with bounded sender-side retries and view
  refresh; a non-owner receiver may discard or nack-and-hint.
- **Activation**: a message for an owned but not-yet-live target
  triggers your create-or-refuse callback before acceptance
  (single-flight per target) — load-or-create application state keyed by
  target id.
- **Single-writer actors**: one bounded mailbox per live target, so
  concurrent messages to a target serialize without your locks.
- **Ephemeral target ids**: allocate a reply id guaranteed to hash to
  your own node — pure placement computation, RAII handle, no store
  write.
- **Six coordination backends, one pair of traits**:
  - `StubStore` — single node, same code path, no infrastructure;
  - `MemoryStore` (feature `test-util`) — in-process tables on the tokio
    clock, the deterministic test twin;
  - `PostgresStore` (feature `postgres`), `CassandraStore` (feature
    `cassandra`), `RedisStore` (feature `redis`) — live databases,
    server-side TTL + CAS/LWT;
  - `ReplicatedStore` (feature `replicated`) — **no external service**:
    membership and lease tables replicated over a SWIM gossip plane
    (foca), with digest pulls and LWW merge.
- SQL statements live in an embedded catalog (`query/queries.toml`), not
  in store code; the wire codec is hand-rolled — **no serde** anywhere
  in the crate.

## Limitations

- **At-least-once, unordered**: duplicate deliveries are possible (ask
  responses are deduplicated by the requester); durability and ordering
  stay application-level.
- **Ephemeral ids are never leased**: a reconfiguration that moves one
  discards its in-flight return traffic — accepted limitation; durable
  replies are a recorded future remedy.
- **Replicated-backend leases are advisory**: the epoch in `MsgCtx` lets
  your application fence stale work, but the library cannot enforce it
  without a coordinating store; the replicated tables exist only in the
  swarm's memory — a full swarm restart starts from empty.
- **Plaintext TCP only**: v1 assumes a trusted network (the edge owns
  TLS); rustls support is scheduled, not implemented. No HTTP or
  WebSocket carriers in v1 (recorded options).
- **0.x unstable**: the wire protocol, hash seed/framing, public traits
  and config tunables may change; each change bumps MINOR and is a
  coordinated-rollout event.
- Non-member client access (talking to the cluster from outside the
  membership) is an open question, not yet designed.

## Dependencies and features

```toml
[dependencies]
clustard = "0.6.0"
```

Default features: `postgres`, `cassandra`, `redis`, `replicated`,
`test-util` — turn off what you do not use to shrink the tree.

| Feature | Pulls in |
| --- | --- |
| (core) | `tokio`, `async-trait`, `thiserror`, `tracing`, `twox-hash`, `uuid` |
| `postgres` | `tokio-postgres`, `deadpool-postgres`, `toml_edit` (parse-only) |
| `cassandra` | `scylla`, `toml_edit` |
| `redis` | `redis` (connection manager + Lua scripts), `toml_edit` |
| `replicated` | `foca` (SWIM engine, std-only), `rand`, `bytes` |
| `test-util` | nothing extra — `MemoryStore` for tests |

## License

Apache-2.0 — see [LICENSE](LICENSE). Note that the `replicated` feature
depends on [foca](https://crates.io/crates/foca), which is MPL-2.0: a
file-level copyleft that imposes no obligations on your code beyond
keeping foca's own source files under their license.

## Provenance

This project was mostly implemented with the assistance of the locally
hosted Qwen3.8 model + OpenCode, following an iterative, directed
"spec → design → implementation" approach: `docs/REQUIREMENTS.md` and
`docs/DESIGN.md` are written first and reviewed by the owner, the
implementation is then directed against them section by section, and
each verified behavior is marked as such in the design record.
