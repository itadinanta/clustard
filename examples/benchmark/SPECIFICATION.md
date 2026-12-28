# ping — spike specification

> **Historical record (2026-12-23 spike).** The harness has since grown
> the `redis` and `replicated` backends and the `--name` / `--seed`
> cross-process flags (`docs/QuickStart.md`); this spec names the
> spike-era set. Current flag surface: `cargo run --example benchmark --
> ping --help`.

A subcommand of the `benchmark` harness (`examples/benchmark`: `main.rs`
holds the CLI root and tracing, `ping.rs` this spike, `cluster.rs` the
shared backend/node-count harness) that exercises clustard's **ask/tell
fabric** end to end to validate the design (canonical record:
`docs/DESIGN.md`). By default it runs on a **single node**;
`--backend`/`--nodes` turn it into an in-process **multi-node cluster**.
This directory holds the spike: this file (what it must do) and
`DESIGN.md` (how it maps onto clustard).

## Goal

Prove that the DESIGN § 15 module tree, once implemented, actually runs the
core promise of the library:

- named targets placed by HRW, activated lazily by their first message,
- the ask's `from` party in both supported forms: a **named** pinger id
  (`pingerX`, hosted by view placement — the default) and an **ephemeral**
  reply id allocated on request (`--ephemeral`),
- a routed ask → target → ask-answer round trip correlated by `msg_id`,
- the loopback transport carrying real frames (encode → route → decode),
- multi-node mode (`--backend memory|postgresql|cassandra --nodes N`):
  the same behaviors with listeners, pinger ids and replies spread over
  N nodes by HRW placement, messages genuinely crossing node boundaries
  over loopback TCP.

## Command line

| flag | default | meaning |
|---|---|---|
| `--backend <BACKEND>` | `stub` | coordination backend: `stub` (single node, loopback carrier), `memory` (shared in-process tables), `postgresql` (alias `postgres`), `cassandra` — the live backends need a reachable dev database |
| `--nodes <N>` | `1` for `stub`, `3` otherwise | number of cluster nodes in this process; `stub` accepts only `1` |
| `--db-host <HOST>` | `127.0.0.1` | database host (`postgresql`/`cassandra`) |
| `--db-port <PORT>` | `15432` postgresql, `9042` cassandra | database port (`postgresql`/`cassandra`) |
| `--db-name` / `--db-user` / `--db-password` | `rnkr` | database credentials (`postgresql` only; each run creates and drops its own fresh schema) |
| `-n`, `--listeners <N>` | `10` | spawn N message listeners, each bound to the named target `pingee0` … `pingee{N-1}` |
| `-m`, `--senders <M>` | `1` | spawn M message pingers (senders): named `pinger0` … `pinger{M-1}` by default |
| `--ephemeral` | off | pingers send from ephemeral reply ids (`ClusterNode::allocate`, one per pinger, RAII for the run) instead of the named `pingerX` ids |
| `-i`, `--interval <SECS>` | `1.0` | each sender pings at this interval |
| `-k`, `--count <K>` | `10` | total pings sent across all senders before terminating |
| `--timeout <SECS>` | `2.0` | per-ask pong deadline |
| `--no-local-bypass` | off | deliver self-owned traffic over the node's own connection instead of the registry bypass (`Config::local_bypass = false`) — the uniform wire path measured in LATENCY.md |
| `--backoff-ms <MS>`, `--queue-frames <N>`, `--attempts <N>` | library defaults | hidden measurement knobs: override `view_refresh_backoff` / `peer_queue_frames` / `send_attempts` at node init (the LATENCY.md suspect sweep) |
| `-v` (repeatable) | — | clustard internal logging: none = `warn`, `-v` = `info`, `-vv` = `debug`, `-vvv` = `trace` (on stderr) |

## Behavior

**Listeners.** Each listener is the `Target` handler of its named target.
On receiving a `"ping"` ask message it replies `"pong"` to the sender (per
DESIGN § 7 the ask answer is routed back to the request's `from` id by
ordinary placement). Any other payload is refused with a diagnostic
(surfaces as `Error::Remote`). Listeners are **activated lazily** by the
first ping that arrives for their target (owner ruling 2026-12-22: lazy
activation is the intended path — no warm-up). The factory refuses any
target id not shaped `pingee{i}` with `i < N` (DESIGN § 3.1: refuse
foreign-shaped ids) — the pingers' `pingerX` shape is refused too: pingers
are send-only identities, nothing is delivered *to* them (see below).

**Pingers (`from` identities).** A pinger sends as one `from` id; two
modes share the ping loop — pick a random `pingeeX` on every interval tick,
`ask` it `"ping"`, log the pong latency to **stdout** or the
timeout/error to **stderr** (counted as a failure):

- **Named mode (default).** The pingers are the named targets `pinger0` …
  `pinger{M-1}`: domain ids the app *builds* — no allocation. A node may
  send as a domain id only while its view places that id on it (R-ID-4),
  so at startup each pinger is placed on the node whose view owns its id
  (`view.owner(pingerX) == node`) and runs there. The single-node stub
  view claims all M ids; on a multi-node cluster the pingers shard over
  the nodes by HRW — the mechanic this mode validates. Pingers are
  **send-only**: ask answers routed back to the placed `pingerX` id
  correlate in the requester's pending-ask table (`msg_id`) and never
  touch the activation path, so no `pingerX` target is ever activated.
- **Ephemeral mode (`--ephemeral`).** Each pinger allocates one ephemeral
  target id (DESIGN § 3.1, `ClusterNode::allocate`) and holds the RAII
  handle for its whole run. On a multi-node cluster the allocations
  round-robin over the nodes — every allocated id is placed on its
  allocating node by construction.

**Termination.** After K pings have been sent (shared counter across
pingers), the pingers stop, the ephemeral handles drop (ephemeral mode),
every node shuts down gracefully in reverse start order (DESIGN § 11),
the per-run schema/keyspace is dropped (`postgresql`/`cassandra`), and
the process exits.

## Output

- stdout, first line: `backend <backend>, <count> node(s): <identity, …>`
  (printed by `cluster.rs` once the cluster has formed)
- stdout, `--ephemeral` only, once per pinger before the run:
  `sender <m> (<node identity>): ephemeral reply id <target debug>` —
  the ephemeral id is a binary blob, so it appears once here rather than
  on every ping line
- stdout, one line per successful round trip (`<pinger>` is `pinger<m>` in
  named mode, `sender <m>` with `--ephemeral`; each endpoint id is
  annotated with the `name@boot_id` identity of its hosting node — the
  sender's own node, the receiver's owner per the sender's routing view):
  `seq <seq>  <pinger>(<sender node>) → pingee<i>(<receiver node>): pong in <ms> ms`
- stderr, one line per failed send: `…: no pong: <error>` (or unexpected
  reply), with the same node annotations
- stdout, final summary: `<K> pings sent, <failed> failed`
- exit code: `0` iff every ping got its pong, `1` otherwise (or on
  startup failure)

## Spike environment (deliberate simplifications)

- **one process** — every node is a `ClusterNode` task in this process;
  `--nodes N` runs N of them
- **default backend: `stub` + loopback transport** — the single-node
  mode: the `Transport` seam is filled with in-process duplex streams
  (DESIGN § 8 establishment seam); frames run through the full codec and
  handshake but never touch a socket, and the node needs no listener
  (R-SNG-2). The `StubStore` pair gives self-row membership + epoch-1
  grants (DESIGN § 5)
- **multi-node backends run real loopback TCP** — `memory` (shared
  in-process tables), `postgresql` and `cassandra` (live dev databases).
  Each node reserves an ephemeral loopback port handed to both the store
  (stamped into its membership row) and the builder's peer listener, so
  peers dial the real bound port — the `tests/fabric_*.rs` pattern. Nodes
  start sequentially and the harness waits for every view to hold every
  member before pinging
- **fresh schema/keyspace per run** (`clustard_bench_<pid>_<nanos>`) for
  the live backends, dropped at teardown (best effort)
- `Ownership::View` (default); no exclusive-lease path (Stage 4)

## Out of scope for this spike

Churn (member join/leave mid-run), TLS, `Ownership::Exclusive` +
`MsgCtx.epoch`, fan-out, receiver forwarding, metrics, and cross-process
clusters (all nodes share one process). These belong to the later stages
of DESIGN § 18. Named mode shards pingers across nodes by HRW placement;
topology-stability ergonomics beyond the initial formation wait (e.g.
re-claiming pingers if membership changes mid-run) are deliberately
deferred.

## Running

`ping` is a subcommand of the `benchmark` harness (tracing and CLI
wiring live in `main.rs`; the spike logic in `ping.rs`, the cluster
harness in `cluster.rs`):

```console
$ cargo run --example benchmark                    # error: subcommand required
$ cargo run --example benchmark -- ping            # stub: 10 listeners, 1 named pinger (pinger0), 1 s, 10 pings
$ cargo run --example benchmark -- ping -k 50 -i 0.1 -m 4 -n 8 --timeout 1 -vv
$ cargo run --example benchmark -- ping --ephemeral -m 4   # ephemeral reply ids instead of pinger0..pinger3
$ cargo run --example benchmark -- ping --backend memory --nodes 3 -m 4   # 3-node in-process cluster over loopback TCP
$ cargo run --example benchmark -- ping --backend postgresql --nodes 3    # live PG (127.0.0.1:15432 dev default)
$ cargo run --example benchmark -- ping --backend cassandra --nodes 3     # live Cassandra (127.0.0.1:9042)
```
