# ping — ask round-trip anatomy

Layer-by-layer breakdown of what one ask costs on the single-node loopback
spike, drawn before any instrumentation is added. Claims are tagged:
**[code]** = read off the implementation, **[measured]** = spike runs,
**[hypothesis]** = to be confirmed by the measurements below.

## Stimulus semantics (what the flags actually do)

`-m M` = M pingers, each ticking every `-i` seconds (**first tick
immediate**); `-k K` = a **shared** budget across all pingers. So
`-m 500 -k 1000` is a **500-ping wave at t=0 and a second at t≈1 s**,
then termination — two synchronized bursts, not a steady stream. The
wave structure matters for reading the numbers: every wave re-hits the
fresh-target activation path (wave 1) and the full-queue contention
(both waves).

## Measured behavior (release, single node, loopback)

`-m 500 -k 1000` unless noted; p50/p90/max over the completed round
trips; spike knobs `--backoff-ms` / `--queue-frames` / `--attempts`
override the `Config` defaults (100 ms / 256 / 3).

| run | p50 | p90 | max | observation |
|---|---|---|---|---|
| `-m 1 -k 30 --no-local-bypass` | 0.124 ms | 0.155 | 0.205 | wire-path per-request floor |
| `-m 1 -k 30` (bypass) | 0.083 ms | 0.117 | 0.154 | bypass floor (~1/3 lower) |
| `--no-local-bypass` (all defaults) | **105.6 ms** | 205.7 | 208.0 | **clusters at ~103 and ~203 ms** |
| `… --backoff-ms 1` | 7.6 ms | 10.6 | 12.3 | clusters move with the backoff → suspect 1 **confirmed** |
| `… --queue-frames 4096` | 5.1 ms | 10.1 | 11.5 | queue depth is the congestion, backoff the quantizer |
| `… --attempts 1` | 3.8 ms | 11.7 | 14.1 | successes only: **201/1000 terminal `Busy`** — ~20 % of requests hit `Busy` at least once |
| defaults (bypass on) | **2.3 ms** | 7.1 | 8.7 | **clusters gone with untuned defaults** |
| `… --backoff-ms 1 --queue-frames 4096` | 4.3 ms | 8.4 | 10.0 | no tuning needed once self-traffic skips the wire |

The 100 ms quantum is a config value, not physics: `Error::Busy`
(transport queue *or* registry saturation) is retryable
(`run_exchange` + `retryable_send`), and every retry sleeps the full
`view_refresh_backoff` — µs-scale congestion paid in 100 ms units. The
sweep confirms it: the clusters move exactly with the flag values.
`Config::local_bypass` (default `true`) removes the self-conn queue
from self-owned traffic entirely: wave congestion drops from 105.6 ms
to 2.3 ms p50, because the 256-frame queue shared by requests *and*
routed responses is no longer on the path at all.

## Diagram 1 — warm round trip (target already activated)

With `local_bypass = false` (`--no-local-bypass`) the node owns every
target and the message still leaves through the peer connection —
uniform self-routing. The same node's traffic shares **one outbound
queue + one writer task** for both directions (Ask out, routed Response
back). With the default bypass the diagram collapses to: pinger task →
`Registry::dispatch` → mailbox → handler spawn → oneshot back to the
pinger — ~3 wake-ups and 1 spawn, no codec, no duplex, no shared queue.

```mermaid
sequenceDiagram
    autonumber
    participant P as pinger task
    participant Q as self-conn outbound queue (256 frames)
    participant W as writer task (one, shared)
    participant X as loopback duplex (64 KiB)
    participant R as accept reader task
    participant G as registry live-map (tokio Mutex)
    participant B as mailbox task pingX
    participant H as handler task (spawned per message)
    participant T as response task (spawned per ask)
    participant S as reply-routing task
    participant D as dial reader task

    P->>P: run_exchange: stop check, check_hosted(from), caps, owner = view.owner(target), pending[msg_id] insert
    P->>Q: try_send(Ask)
    Note over P: parks on oneshot rx (ask deadline)

    Q->>W: recv wakes
    W->>W: encode(Ask)
    W->>X: write_all
    X->>R: read wakes, decode(Ask)
    R->>R: accept_refusal: view.owner(target)
    R->>G: dispatch: lock live, warm hit, clone tx, unlock
    G->>B: mailbox try_send(envelope)
    R->>T: spawn response task, reader stays free while it awaits the handler oneshot

    B->>H: spawn handler ask (panic isolation, per message)
    H->>H: PingListener::ask: ping -> Ok(pong)
    H-->>B: JoinHandle resolves, mailbox sends result on respond oneshot

    B-->>T: oneshot resolves
    T->>S: route_reply(Response) -> reply_tx queue (256 frames)
    S->>S: owner = view.owner(from), for_member, same self-conn
    S->>Q: try_send(Response)

    Q->>W: recv wakes
    W->>W: encode(Response)
    W->>X: write_all
    X->>D: read wakes, decode(Response)
    D->>D: ownership check, on_response: pending.remove, resolve oneshot
    D->>P: waiter wakes, elapsed logged
```

Cost shape **[code]**: **11 task wake-ups**, **2 duplex crossings**, **2
spawns per message** (handler + response task), **2 slots of the shared
256-frame queue** per round trip, **3 singleton serialization points**
(writer task, accept reader task, routing task). No byte ever leaves the
process; each hop is only scheduler + mpsc + codec work. The ~0.1 ms
floor at `-m 1` ≈ 11 wake-ups at a few-to-tens of µs each (cross-worker
handoffs dominate when the runtime has more workers than the chain has
parallelism) **[hypothesis]**.

## Diagram 2 — cold path: first message to a fresh target

Why the first ping to each `pingX` is slower **[code]**: `dispatch` holds
the **global** `live` mutex across `factory.activate` (coarse
single-flight, `src/routing/registry.rs`) — while one target activates,
every other inbound frame on every connection queues behind the same
mutex, and the accept reader is blocked inside its `handle_frame` loop.
Activation also spawns the mailbox task, adding a task creation per
target. After activation the target rides the warm path (diagram 1).

```mermaid
sequenceDiagram
    autonumber
    participant R as accept reader task
    participant G as registry live-map (tokio Mutex)
    participant F as PingFactory::activate
    participant O as other inbound frames

    R->>G: dispatch: lock live
    G->>G: miss, permit try_acquire (max_concurrent_activations)
    Note over G,R: the live lock is HELD across activate
    G->>F: factory.activate(pingX) under activation_timeout
    O--xG: every other dispatch waits here (convoy)
    F-->>G: Some(handler)
    G->>G: spawn mailbox task, insert entry, unlock
    G->>O: convoy released, queue drains
```

## Diagram 3 — burst: why `-m 500` clusters at 100/200 ms

All pingers tick on `tokio::time::interval` with the first tick immediate,
so a whole wave resumes in the same scheduler instant and every pinger
`try_send`s into **the same** 256-frame self-conn queue before anyone
parks (wave 2 at t≈1 s repeats it). Overflow is `Busy` → the retry path
**sleeps the full `view_refresh_backoff` (100 ms)** and tries again —
while the queue actually drains in ~µs-to-ms. That is the quantization:
~103 ms ≈ 1 backoff, ~203–205 ms ≈ 2 backoffs **[confirmed]** — with
`--backoff-ms 1` the clusters collapse to p50 7.6 ms, and with
`--attempts 1` exactly 201/1000 requests fail terminal `Busy` (the
congestion itself is real; the 100 ms price was not).

```mermaid
sequenceDiagram
    autonumber
    participant A as pingers 1..256
    participant B as pingers 257..500
    participant Q as self-conn outbound queue (256)
    participant W as writer task
    participant K as retry timer (view_refresh_backoff = 100 ms)

    Note over A,B: same tick, wave wakes in one burst
    A->>Q: try_send(Ask), first ~256 accepted
    B->>Q: try_send(Ask)
    Q--xB: Full -> Error::Busy (retryable)
    B->>K: remove pending, sleep 100 ms
    loop queue drains meanwhile (writer ~µs per frame)
        W->>W: recv, encode, write
    end
    Note over B: t+100 ms wave 2
    B->>Q: retry try_send
    alt queue has room
        Q-->>B: Ok, round trip completes at ~103 ms
    else still full (also consumed by routed Responses)
        B->>K: sleep again -> completes at ~203 ms
    end
```

Compounding factors **[code]**:

- Each round trip needs **two** slots on the same queue (the Ask out and
  the routed Response back), so 256 slots ≈ 128 in-flight exchanges.
- The routed Response also queues behind *all remaining Asks* in the
  writer's drain order — replies head-of-line block behind the burst
  they are answering.
- `reply_tx` (response routing hand-off) is the same `peer_queue_frames`
  bound — a second 256 choke on the way back.

## Suspects, ranked, with the experiment that discriminates each

| # | Suspect | Evidence | Discriminator |
|---|---|---|---|
| 1 | `Busy` retry granularity: 100 ms backoff for µs-scale queue congestion | **CONFIRMED**: `--backoff-ms 1` moves the clusters (105.6 → 7.6 ms p50); `--attempts 1` shows 201/1000 requests hit `Busy` **[measured]** | done — clusters move exactly with the flag values |
| 2 | No local short-circuit: self-owned traffic pays codec + duplex + 4 extra task hops (writer, accept reader, routing, dial reader) | **RESOLVED**: `Config::local_bypass` (default `true`, `tests/local_bypass.rs`) delivers self-owned envelopes straight to the registry — burst p50 105.6 → 2.3 ms with default knobs, floor 0.124 → 0.083 ms **[measured]** | done — `--no-local-bypass` keeps the wire path measurable |
| 3 | 2 spawns + ~11 wakeups per message on the floor path | wire floor 0.124 ms **[measured]**; bypass floor 0.083 ms ≈ 3 wakeups + 1 spawn **[code]** | per-hop `tracing::trace!` keyed by `msg_id` at `-m 1` — attributes the floor; also a test-build without the panic-isolation spawn |
| 4 | Global `live` mutex held across activation (first-message convoy) | diagram 2 **[code]**; user-observed post-activation speedup **[measured]** | `-m 1` first-ping-vs-steady per target; per-target single-flight map would flatten only other targets' first messages (the bypass does **not** touch `dispatch`, so this still applies) |
| 5 | Synchronized pinger ticks (spike artifact, not library) | same-tick wave **[code]**, confirmed by the two-wave structure (stimulus section) | jitter the interval per pinger — burst quantization at t>0 should vanish |

Suspect 1 is confirmed and mooted for self-traffic by suspect 2's
implementation (remote traffic still pays the 100 ms quantum — a separate
`busy_retry_backoff` decoupled from view refresh is the recorded
refinement). 3 and 4 now dominate what remains: the ~0.08 ms floor
(handler spawn + wake-ups) and the activation convoy. Suspect 5 stays a
spike-side artifact; fixing it (per-pinger jitter) is the next
measurement step if finer attribution is wanted.

## Status

Step 1 (parameter sweep) and step 2 (`local_bypass`) are done: the spike
carries hidden `--backoff-ms` / `--queue-frames` / `--attempts` knobs and
a `--no-local-bypass` switch; the library gained `Config::local_bypass`
(default `true`, DESIGN § 7, verified by `tests/local_bypass.rs`). The
wire-path diagrams above describe `--no-local-bypass`; with the default
bypass, self-owned sends never touch a connection. Remaining suspects:
3 (floor hops), 4 (activation convoy), 5 (tick jitter).
