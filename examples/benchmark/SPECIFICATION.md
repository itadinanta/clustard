# ping — spike specification

A subcommand of the `benchmark` harness (`examples/benchmark`: `main.rs`
holds the CLI root and tracing, `ping.rs` this spike) that exercises
clustard's **ask/tell fabric** end to end on a **single node**, to
validate the design (canonical record: `docs/DESIGN.md`). This directory
holds the spike: this file (what it must do) and `DESIGN.md` (how it maps
onto clustard).

## Goal

Prove that the DESIGN § 15 module tree, once implemented, actually runs the
core promise of the library:

- named targets placed by HRW, activated lazily by their first message,
- the ask's `from` party in both supported forms: a **named** pinger id
  (`pingerX`, hosted by view placement — the default) and an **ephemeral**
  reply id allocated on request (`--ephemeral`),
- a routed ask → target → ask-answer round trip correlated by `msg_id`,
- the loopback transport carrying real frames (encode → route → decode).

## Command line

| flag | default | meaning |
|---|---|---|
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
  so at startup the app claims exactly the ids with
  `view.owner(pingerX) == self` and starts one pinger task per claimed id.
  The single-node stub view claims all M ids; on a multi-node cluster
  each node would serve only its HRW subset — the mechanic this mode
  validates. Pingers are **send-only**: ask answers routed back to the
  placed `pingerX` id correlate in the requester's pending-ask table
  (`msg_id`) and never touch the activation path, so no `pingerX` target is
  ever activated.
- **Ephemeral mode (`--ephemeral`).** Each pinger allocates one ephemeral
  target id (DESIGN § 3.1, `ClusterNode::allocate`) and holds the RAII
  handle for its whole run.

**Termination.** After K pings have been sent (shared counter across
pingers), the pingers stop, the ephemeral handles drop (ephemeral mode),
the node shuts down gracefully (DESIGN § 11), and the process exits.

## Output

- stdout, one line per successful round trip (`<pinger>` is `pinger<m>` in
  named mode, `sender <m>` with `--ephemeral`):
  `seq <seq>  <pinger> → pingee<i>: pong in <ms> ms`
- stderr, one line per failed send: `…: no pong: <error>` (or unexpected
  reply)
- stdout, final summary: `<K> pings sent, <failed> failed`
- exit code: `0` iff every ping got its pong, `1` otherwise (or on
  startup failure)

## Spike environment (deliberate simplifications)

- **one node / one process** — the view contains exactly this node
- **loopback transport** — the `Transport` seam is filled with in-process
  duplex streams (DESIGN § 8 establishment seam); frames run through the
  full codec and handshake but never touch a socket, and the node needs no
  listener (R-SNG-2)
- **`StubStore`** — the single-node in-memory membership + lease pair
  (DESIGN § 5): self-row membership, epoch-1 lease grants
- `Ownership::View` (default); no exclusive-lease path (Stage 4)

## Out of scope for this spike

Multi-node clusters, TCP/TLS transports, Postgres store, churn (member
join/leave mid-run), `Ownership::Exclusive` + `MsgCtx.epoch`, fan-out,
receiver forwarding, metrics. These belong to the later stages of DESIGN
§ 18. Named mode prefigures multi-node pinger sharding (each node claims
its placement subset); the clustering ergonomics around it — e.g. only
starting to ping once the topology has stabilized — are deliberately
deferred to the multi-node spike with it.

## Running

`ping` is a subcommand of the `benchmark` harness (tracing and CLI
wiring live in `main.rs`; the spike logic in `ping.rs`):

```console
$ cargo run --example benchmark                    # error: subcommand required
$ cargo run --example benchmark -- ping            # 10 listeners, 1 named pinger (pinger0), 1 s, 10 pings
$ cargo run --example benchmark -- ping -k 50 -i 0.1 -m 4 -n 8 --timeout 1 -vv
$ cargo run --example benchmark -- ping --ephemeral -m 4   # ephemeral reply ids instead of pinger0..pinger3
```
