# ping — ask round-trip anatomy

Layer-by-layer breakdown of what one ask costs on the single-node loopback
spike, drawn before any instrumentation is added. Claims are tagged:
**[code]** = read off the implementation, **[measured]** = spike runs,
**[hypothesis]** = to be confirmed by the measurements below.

## Measured behavior (release, single node, loopback)

| run | latency | observation |
|---|---|---|
| `-m 1 -k 50` | ~0.04–0.3 ms | per-request floor: pure task-scheduling hops |
| `-m 50 -k 100` | ~0.06–0.6 ms | mild growth: shared pipeline, more wakeups contending for workers |
| `-m 500 -k 1000` | ramp to ~10 ms, then **clusters at ~103 and ~203–205 ms** | quantized at multiples of ~100 ms — `Config::view_refresh_backoff` |
| first ping to a fresh `pingX` | noticeably slower | first-message activation (see diagram 2) |

The 100 ms quantum is a config value, not physics:
`view_refresh_backoff = 100 ms` × `send_attempts = 3`, retried on
`Error::Busy` (queue backpressure), which the client treats as retryable
(`src/api/client.rs`, `run_exchange` + `retryable_send`).

## Diagram 1 — warm round trip (target already activated)

The node owns every target, yet the message still leaves through the peer
connection: there is **no local short-circuit** (DESIGN deviation 6 —
uniform self-routing). The same node's traffic shares **one outbound
queue + one writer task** for both directions (Ask out, routed Response
back).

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

All pingers share one `tokio::time::interval`-style tick pattern, so a
whole wave resumes in the same scheduler instant and every pinger
`try_send`s into **the same** 256-frame self-conn queue before anyone
parks. Overflow is `Busy` → the retry path **sleeps the full
`view_refresh_backoff` (100 ms)** and tries again — while the queue
actually drains in ~µs-to-ms. That is the quantization: ~103 ms ≈ 1
backoff, ~203–205 ms ≈ 2 backoffs **[code + measured shape; the exact
attribution is hypothesis until measured]**.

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
| 1 | `Busy` retry granularity: 100 ms backoff for µs-scale queue congestion | 103/203/205 clusters at `-m 500` **[measured]**; 256-slot queue, retry loop **[code]** | rerun `-m 500` with `view_refresh_backoff` = 1 ms and/or `peer_queue_frames` = 4096 — clusters must move with the values |
| 2 | No local short-circuit: self-owned traffic pays codec + duplex + 4 extra task hops (writer, accept reader, routing, dial reader) | deviation 6 **[code]** | local-delivery bypass in the send path: when `owner == self`, hand to `Registry::dispatch` directly (Responses resolve `on_response` inline) — floor should drop several hops |
| 3 | 2 spawns + ~11 wakeups per message on the floor path | hop count from diagram 1 **[code]**, floor ~0.1 ms **[measured]** | per-hop `tracing::trace!` keyed by `msg_id` at `-m 1` — attributes the floor; also a test-build without the panic-isolation spawn |
| 4 | Global `live` mutex held across activation (first-message convoy) | diagram 2 **[code]**; user-observed post-activation speedup **[measured]** | `-m 1` first-ping-vs-steady per target; per-target single-flight map would flatten only other targets' first messages |
| 5 | Synchronized pinger ticks (spike artifact, not library) | same-tick wave **[code]** | jitter the interval per pinger — burst quantization at t>0 should vanish |

Suspect 5 is a spike-side measurement artifact and worth fixing first so
the others are measured against a steady stimulus. Suspect 1 is the
dominant tail cause at high `-m`; 2 and 3 dominate the `-m 1` floor.

## Status

No instrumentation has been added yet — everything above is code reading
plus the already-measured spike runs. Planned next step (needs owner
go-ahead): config-override flags on the spike for suspects 1 and 5
(no library change), then trace-level per-hop events for suspects 2–3.
