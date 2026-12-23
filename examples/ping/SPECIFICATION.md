# ping — spike specification

A clap CLI application that exercises clustard's **ask/tell fabric** end to
end on a **single node**, to validate the design (canonical record:
`docs/DESIGN.md`). This directory holds the spike: `main.rs` (the CLI),
this file (what it must do) and `DESIGN.md` (how it maps onto clustard).

## Goal

Prove that the DESIGN § 15 module tree, once implemented, actually runs the
core promise of the library:

- named targets placed by HRW, activated lazily by their first message,
- an ephemeral reply id allocated on request and used as the ask's `from`,
- a routed ask → target → ask-response round trip correlated by `msg_id`,
- the loopback transport carrying real frames (encode → route → decode).

## Command line

| flag | default | meaning |
|---|---|---|
| `-n`, `--listeners <N>` | `10` | spawn N message listeners, each bound to the named target `ping0` … `ping{N-1}` |
| `-m`, `--senders <M>` | `1` | spawn M ephemeral message senders |
| `-i`, `--interval <SECS>` | `1.0` | each sender pings at this interval |
| `-k`, `--count <K>` | `10` | total pings sent across all senders before terminating |
| `--timeout <SECS>` | `2.0` | per-ask pong deadline |
| `-v` (repeatable) | — | clustard internal logging: none = `warn`, `-v` = `info`, `-vv` = `debug`, `-vvv` = `trace` (on stderr) |

## Behavior

**Listeners.** Each listener is the `Target` handler of its named target.
On receiving a `"ping"` ask message it replies `"pong"` to the sender (per
DESIGN § 7 the ask response is routed back to the request's `from` id by
ordinary placement). Any other payload is refused with a diagnostic
(surfaces as `Error::Remote`). Listeners are **activated lazily** by the
first ping that arrives for their target (owner ruling 2026-12-22: lazy
activation is the intended path — no warm-up). The factory refuses any
target id not shaped `ping{i}` with `i < N` (DESIGN § 3.1: refuse
foreign-shaped ids).

**Senders.** Each sender allocates one ephemeral target id (DESIGN § 3.1,
`ClusterNode::allocate`), holds the RAII handle for its whole run, picks a
random `pingX` on every interval tick, and `ask`s it `"ping"`. On a pong it
logs the ping→pong round-trip latency to **stdout**; on timeout or any
error it logs to **stderr** and counts a failure.

**Termination.** After K pings have been sent (shared counter across
senders), senders stop, the ephemeral handles drop, the node shuts down
gracefully (DESIGN § 11), and the process exits.

## Output

- stdout, one line per successful round trip:
  `seq <seq>  sender <m> → ping<i>: pong in <ms> ms`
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
§ 18.

## Running

```console
$ cargo run --example ping                       # 10 listeners, 1 sender, 1 s, 10 pings
$ cargo run --example ping -- -k 50 -i 0.1 -m 4 -n 8 --timeout 1 -vv
```
