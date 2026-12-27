# Quick Start

Run the `benchmark` example to see clustard's fabric work end to end: it
starts real `ClusterNode`s over loopback TCP and exercises the three
message-layer behaviors — **cluster create/join**, **ask/reply** (ping,
with named or ephemeral sender ids) and **tell** (one-directional relay).
No application code is needed for any of it; the source pointers at the
bottom map each behavior to the file to read.

## Prerequisites

- A stable Rust toolchain (edition 2024).
- Nothing else for the default demo, the `memory` backend or the
  `replicated` backend — those need no external services.
- Optional, for the live-database backends (dev defaults shown):
  PostgreSQL on `127.0.0.1:15432`, Cassandra on `127.0.0.1:9042`, or
  Redis/Valkey on `127.0.0.1:6379`. Override with `--db-host` /
  `--db-port` (plus `--db-name` / `--db-user` / `--db-password` for
  PostgreSQL). Each run creates its own fresh schema / keyspace / db and
  cleans it up at teardown.

Build the example (all store features are default-on):

```console
$ cargo build --example benchmark
```

## 1. Single node — the fastest look

The default `stub` backend runs one node with the in-process stub stores
and the in-process loopback carrier:

```console
$ cargo run --example benchmark -- ping
```

Ten named listeners (`pingee0`..`pingee9`) answer `ping` asks with `pong`;
one named pinger (`pinger0`) sends 10 pings at 1 s intervals and logs the
round-trip latency. Tunables: `-n` listeners, `-m` senders, `-k` total
pings, `-i` interval seconds, `--timeout` per-ask deadline, `-v`/`-vv`
for info/debug logging.

## 2. N-node cluster in one process

Every non-stub backend runs N real nodes over loopback TCP sharing one
coordination store. With `memory` no database is involved — the store is
an in-process table set (feature `test-util`):

```console
$ cargo run --example benchmark -- ping --backend memory --nodes 3
```

The same works against a live database:

```console
$ cargo run --example benchmark -- ping --backend postgresql --nodes 3
$ cargo run --example benchmark -- ping --backend cassandra --nodes 3
$ cargo run --example benchmark -- ping --backend redis --nodes 3
```

Each node registers itself in the shared membership table (store-side
TTL heartbeat), computes the same content-hashed view, and claims the
targets HRW placement puts on it. Pingers run on the node that places
their id, so the sharding is visible in the logs (`-v`).

## 3. Cluster across separate processes, no database — `replicated`

The `replicated` backend has no database at all: membership and leases
are replicated between the nodes over a SWIM gossip plane. To watch a
cluster form **across two processes**, start a seed node and read its
gossip address off stdout:

```console
$ cargo run --example benchmark -- ping --backend replicated --nodes 1 --name alpha -k 100 -i 0.2 --ephemeral
node alpha-1 gossip at 127.0.0.1:41237
...
```

Then join a second process to it (the address printed above):

```console
$ cargo run --example benchmark -- ping --backend replicated --nodes 1 --name beta --seed 127.0.0.1:41237 -k 50 -i 0.2 --ephemeral
```

Notes:

- `--name` is the node-name base; member identity is the name, so joining
  processes must pick **distinct** bases (`alpha`, `beta`, …).
- A node given `--seed` waits for the join to be acknowledged before it
  starts pinging (bail-out after 5 s if the seed is unreachable).
- `--ephemeral` sends from ids allocated by `ClusterNode::allocate`,
  guaranteed by placement to live on the sender's own node — the simple
  posture for a hand-joined swarm.
- Kill the seed process: after the failure detector marks it Down, the
  survivor reroutes traffic that placement moved to it — and re-joins
  work again when it comes back with a new boot id.
- In-process `--nodes N` replicated runs chain-seed automatically
  (node *i* on node *i-1*); `--seed` is only needed to join an existing
  external swarm.

## 4. Tell — one-directional messaging

`roundrobin` is the tell demo: N named targets form a ring and a single
`hello {seq}` token circulates it. Each hop is a **tell** — the sender
awaits only the receiving node's `Ack` (accepted after activation), no
reply payload ever comes back:

```console
$ cargo run --example benchmark -- roundrobin --backend memory --nodes 3 -n 6 -k 12
```

The run stops after `-k` sends; the summary reports Acked vs failed
hops. All backends accepted by `ping` work here too.

## Where to read this in the source

All three behaviors live in `examples/benchmark/`:

| Behavior | Source |
| --- | --- |
| **Cluster create / join** | `examples/benchmark/cluster.rs` — backend selection (`Backend`, `ClusterOpts`) and `Cluster::start`: reserves a loopback port per node, hands the same address to the store and the node builder, starts each `ClusterNode`, wires replicated seeds (`--seed`, chain-seeding, join wait). |
| **Ask / reply (ping, ephemeral)** | `examples/benchmark/ping.rs` — `PingListener` implements the `Target` trait (`ask` answers `ping` with `pong`, line 124); the pinger sends with `client.ask_with(&from, target, ...).timeout(d)` (line 228); `--ephemeral` ids come from `node.allocate()` (line 306, RAII handle held for the run). |
| **Tell (one-directional)** | `examples/benchmark/roundrobin.rs` — the relay hop `node.client().tell(&self.id, next_target, ...)` (line 193) and the harness's kick-off send (line 284). |

The library-side API for all of this: `ClusterNode` (start via its
builder, `allocate` for ephemeral ids, `client()` for messaging) and
`Client` (`ask` / `ask_with` / `ask_anon` / `tell`), documented in the
rustdoc (`cargo doc --open`).

## Running the test suites

The always-running suites cover the stub, memory and replicated backends:

```console
$ cargo test
```

Live-backend suites are env-gated and need the corresponding dev server:

```console
$ CLUSTARD_POSTGRES_TEST=1 cargo test --test postgres_store --test fabric_postgres
$ CLUSTARD_CASSANDRA_TEST=1 cargo test --test cassandra_store --test fabric_cassandra
$ CLUSTARD_REDIS_TEST=1 cargo test --test redis_store --test fabric_redis
```
