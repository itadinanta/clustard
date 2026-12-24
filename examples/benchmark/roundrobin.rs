//! `roundrobin` — the `benchmark` harness's token-ring relay spike.
//!
//! N named targets `roundrobin0`..`roundrobin{N-1}` form a ring and a
//! single `hello {seq}` token circulates it: the harness kicks send 0
//! `roundrobin0` → `roundrobin1`, and when target `I` receives
//! `hello {seq}` it relays `hello {seq+1}` to target `(I+1) % N`. The run
//! stops after K sends (token `hello 0` … `hello {K-1}`): the target
//! holding the last send does not relay — it declares the ring complete
//! and the harness shuts the node down. Induction: send `s` goes
//! `roundrobin{s % N}` → `roundrobin{(s+1) % N}`, so the ring laps every
//! N sends.
//!
//! Relays are **tells**: a hop awaits only the receiving node's `Ack`
//! (accepted after activation, R-PLC-12) — `dispatch` answers before the
//! handler runs, so relay handlers never nest across the whole ring. The
//! token carries its send number, so per-hop progress needs no shared
//! state; the shared counters only aggregate the summary. Delivery is
//! at-least-once, but on this single-node carrier Acks cannot be lost, so
//! exactly one token circulates (duplicates would fork the ring — each
//! copy still terminates at `seq == K-1` by the payload check).
//!
//! Everything runs in one process over the in-process loopback transport
//! with the [`StubStore`] pair, like `ping`.

use std::{
    process::ExitCode,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use clap::Args;
use clustard::{
    Client, ClusterNode, Config, Factory, LeaseStore, MembershipStore, MsgCtx, NodeIdentity,
    StubStore, Target, TargetId,
};

/// The token payload word: a token is `hello {seq}`.
const HELLO: &str = "hello";
/// Ring target id prefix: target `n` is `roundrobin{n}`.
const TARGET_PREFIX: &str = "roundrobin";
/// The loopback carrier ignores the address; the stub store only stamps it
/// into the membership row.
const LOOPBACK_ADDR: &str = "loopback";

/// Ring target id `roundrobin{index}`.
fn roundrobin_target(index: usize) -> TargetId {
    TargetId::new(format!("{TARGET_PREFIX}{index}").into_bytes())
}

/// Wire form of token `hello {seq}`.
fn hello_payload(seq: u64) -> Vec<u8> {
    format!("{HELLO} {seq}").into_bytes()
}

/// Parse a received token: `hello {seq}` → `Some(seq)`, anything else
/// `None`.
fn parse_seq(payload: &[u8]) -> Option<u64> {
    let text = std::str::from_utf8(payload).ok()?;
    text.strip_prefix(HELLO)?.strip_prefix(' ')?.parse().ok()
}

/// Options for the `roundrobin` subcommand.
#[derive(Args, Debug)]
pub(super) struct RoundRobinArgs {
    /// number of named ring targets: roundrobin0..roundrobin{N-1}
    #[arg(short = 'n', long, default_value_t = 10)]
    targets: usize,

    /// stop after K sends (tokens `hello 0` .. `hello {K-1}`)
    #[arg(short = 'k', long, default_value_t = 10, value_name = "K")]
    count: u64,

    /// per-hop tell Ack deadline in seconds
    #[arg(long, default_value_t = 2.0, value_name = "SECS")]
    timeout: f64,

    /// overall cap on waiting for the ring to finish K sends
    #[arg(long, default_value_t = 30.0, value_name = "SECS")]
    deadline: f64,

    /// measurement knob: override `Config::view_refresh_backoff` (ms)
    #[arg(long, hide = true, value_name = "MS")]
    backoff_ms: Option<u64>,

    /// measurement knob: override `Config::peer_queue_frames`
    #[arg(long, hide = true, value_name = "FRAMES")]
    queue_frames: Option<usize>,

    /// measurement knob: override `Config::send_attempts`
    #[arg(long, hide = true, value_name = "N")]
    attempts: Option<u32>,

    /// route self-owned traffic over the node's own connection instead of
    /// the local registry bypass (`Config::local_bypass = false`)
    #[arg(long)]
    no_local_bypass: bool,
}

/// Ring state shared by every relay and the harness: the run parameters,
/// the summary counters and the completion signal.
struct RingRun {
    /// N — the ring length, `(index + 1) % targets` wraps the relay.
    targets: usize,
    /// K — the send cap; send numbers run `0..K`.
    count: u64,
    /// Column width of the largest send number, for the stdout table.
    width: usize,
    /// The node's client, set between `start` and the kick: relays can
    /// only send once activated, and activation is caused by the first
    /// token — which cannot arrive before the kick.
    client: OnceLock<Arc<Client>>,
    /// Successfully Acked sends, kick included; `K` on a clean run.
    sent: AtomicU64,
    failed: AtomicU64,
    /// Signals the end of the run: the last token delivered (`seq ==
    /// K-1`), or a broken relay chain. `Notify` stores the permit, so a
    /// ring that finishes before the harness starts waiting is not lost.
    done: tokio::sync::Notify,
}

impl RingRun {
    /// Record a failure and end the run: the single token is gone, so
    /// waiting on `done` would only hit the deadline.
    fn fail(&self) {
        self.failed.fetch_add(1, Ordering::Relaxed);
        self.done.notify_one();
    }
}

/// One ring relay: the `Target` handler of `roundrobin{index}`. On
/// `hello {seq}` it relays `hello {seq+1}` to `(index + 1) % N` — unless
/// `seq` is the last send, which completes the run.
struct Relay {
    index: usize,
    /// This target's own id — the relay sends **as** the target that
    /// received the token (view placement hosts it here: R-ID-4).
    id: TargetId,
    run: Arc<RingRun>,
}

#[async_trait::async_trait]
impl Target for Relay {
    async fn tell(self: Arc<Self>, _ctx: MsgCtx, payload: Vec<u8>) {
        let Some(seq) = parse_seq(&payload) else {
            eprintln!(
                "{TARGET_PREFIX}{}: malformed token {payload:?}, expected `{HELLO} <seq>`",
                self.index
            );
            self.run.fail();
            return;
        };
        if seq + 1 >= self.run.count {
            println!(
                "seq {seq:>w$}  {TARGET_PREFIX}{}: last token delivered, ring complete",
                self.index,
                w = self.run.width
            );
            self.run.done.notify_one();
            return;
        }
        let Some(client) = self.run.client.get() else {
            eprintln!(
                "{TARGET_PREFIX}{}: relay ran before the client was set",
                self.index
            );
            self.run.fail();
            return;
        };
        let next = (self.index + 1) % self.run.targets;
        let next_seq = seq + 1;
        let started = Instant::now();
        match client
            .tell(&self.id, roundrobin_target(next), hello_payload(next_seq))
            .await
        {
            Ok(()) => {
                self.run.sent.fetch_add(1, Ordering::SeqCst);
                println!(
                    "send {next_seq:>w$}  {TARGET_PREFIX}{i} → {TARGET_PREFIX}{next}: {HELLO} acked in {:.3} ms",
                    started.elapsed().as_secs_f64() * 1e3,
                    i = self.index,
                    w = self.run.width
                );
            }
            Err(err) => {
                eprintln!(
                    "send {next_seq:>w$}  {TARGET_PREFIX}{i} → {TARGET_PREFIX}{next}: no Ack: {err}",
                    i = self.index,
                    w = self.run.width
                );
                self.run.fail();
            }
        }
    }

    async fn ask(self: Arc<Self>, _ctx: MsgCtx, payload: Vec<u8>) -> Result<Vec<u8>, Vec<u8>> {
        // The ring is tell-only; an ask is a harness bug or foreign traffic.
        let got = String::from_utf8_lossy(&payload);
        Err(format!(
            "{}: send-only relay, no ask support, got {got:?}",
            self.index
        )
        .into_bytes())
    }
}

/// Create-or-refuse factory: activates exactly `roundrobin0`..`roundrobin
/// {N-1}` and refuses every other shape (DESIGN § 3.1).
struct RingFactory {
    run: Arc<RingRun>,
}

#[async_trait::async_trait]
impl Factory for RingFactory {
    async fn activate(&self, target: TargetId) -> Option<Arc<dyn Target>> {
        let name = std::str::from_utf8(target.as_bytes()).ok()?;
        let index: usize = name.strip_prefix(TARGET_PREFIX)?.parse().ok()?;
        if index >= self.run.targets {
            tracing::debug!(target = ?target, "factory refuses roundrobin index out of range");
            return None;
        }
        tracing::info!(relay = %name, "activating ring relay");
        Some(Arc::new(Relay {
            index,
            id: target,
            run: Arc::clone(&self.run),
        }))
    }
}

/// Kick the ring: send 0, `roundrobin0` → `roundrobin{1 % N}` (N = 1 is
/// the self-loop `roundrobin0` → `roundrobin0`).
async fn kick(client: &Client, run: &RingRun) -> bool {
    let next = 1 % run.targets;
    let started = Instant::now();
    match client
        .tell(
            &roundrobin_target(0),
            roundrobin_target(next),
            hello_payload(0),
        )
        .await
    {
        Ok(()) => {
            run.sent.fetch_add(1, Ordering::SeqCst);
            println!(
                "send {seq:>w$}  {TARGET_PREFIX}0 → {TARGET_PREFIX}{next}: {HELLO} acked in {:.3} ms",
                started.elapsed().as_secs_f64() * 1e3,
                seq = 0u64,
                w = run.width
            );
            true
        }
        Err(err) => {
            eprintln!(
                "send {seq:>w$}  {TARGET_PREFIX}0 → {TARGET_PREFIX}{next}: no Ack: {err}",
                seq = 0u64,
                w = run.width
            );
            run.failed.fetch_add(1, Ordering::Relaxed);
            false
        }
    }
}

/// Entry point for the `roundrobin` subcommand (called from `main`).
pub(super) async fn run(args: RoundRobinArgs) -> ExitCode {
    if args.targets == 0 || args.count == 0 {
        eprintln!("need at least one target and one send");
        return ExitCode::FAILURE;
    }

    let timeout = Duration::from_secs_f64(args.timeout);
    let base = Config::default();
    let config = Config {
        ask_timeout: timeout,
        // § 12 validation requires ask_timeout ≥ activation_timeout.
        activation_timeout: (timeout / 2).min(Duration::from_secs(1)),
        // Measurement knobs, as in `ping`: each flag overrides one init-time
        // tunable; unset keeps the library default.
        view_refresh_backoff: args
            .backoff_ms
            .map_or(base.view_refresh_backoff, Duration::from_millis),
        peer_queue_frames: args.queue_frames.unwrap_or(base.peer_queue_frames),
        send_attempts: args.attempts.unwrap_or(base.send_attempts),
        local_bypass: !args.no_local_bypass,
        ..base
    };

    let run = Arc::new(RingRun {
        targets: args.targets,
        count: args.count,
        width: args.count.ilog10() as usize + 1,
        client: OnceLock::new(),
        sent: AtomicU64::new(0),
        failed: AtomicU64::new(0),
        done: tokio::sync::Notify::new(),
    });

    let store = Arc::new(StubStore::new(LOOPBACK_ADDR));
    let membership: Arc<dyn MembershipStore> = store.clone();
    let leases: Arc<dyn LeaseStore> = store;
    let node = match ClusterNode::builder()
        .identity(NodeIdentity::new("roundrobin-node"))
        .advertise_addr(LOOPBACK_ADDR)
        .stores(membership, leases)
        .factory(Arc::new(RingFactory {
            run: Arc::clone(&run),
        }))
        .loopback_transport()
        .config(config)
        .start()
        .await
    {
        Ok(node) => node,
        Err(err) => {
            eprintln!("node start failed: {err}");
            return ExitCode::FAILURE;
        }
    };
    tracing::info!(
        node = %node.identity(),
        targets = args.targets,
        count = args.count,
        "node started"
    );

    // Must precede the kick: the first token activates `roundrobin1`,
    // whose handler is built from this client.
    if run.client.set(node.client()).is_err() {
        eprintln!("client was set twice (bug)");
        node.shutdown().await;
        return ExitCode::FAILURE;
    }

    // Kick, then wait for the ring to run out (last token delivered) or
    // break (a failed hop ends the run early — the single token is gone).
    // The deadline only guards a lost token: every hop is Acked under
    // `--timeout`, so a live chain always ends within K timeouts.
    if kick(&node.client(), &run).await {
        let deadline = Duration::from_secs_f64(args.deadline);
        if tokio::time::timeout(deadline, run.done.notified())
            .await
            .is_err()
        {
            eprintln!(
                "timed out after {deadline:?} waiting for the ring to finish {} sends",
                args.count
            );
            run.failed.fetch_add(1, Ordering::Relaxed);
        }
    }

    node.shutdown().await;

    // A clean run Acked exactly sends `0..K-1`; duplicates are capped.
    let sent = run.sent.load(Ordering::Relaxed).min(args.count);
    let failed = run.failed.load(Ordering::Relaxed);
    println!("{sent} sends, {failed} failed");
    if failed == 0 && sent >= args.count {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
