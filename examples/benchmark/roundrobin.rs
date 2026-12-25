//! `roundrobin` — the `benchmark` harness's token-ring relay spike.
//!
//! N named targets `roundrobin0`..`roundrobin{N-1}` form a ring and a
//! single `hello {seq}` token circulates it: the harness kicks send 0
//! `roundrobin0` → `roundrobin1`, and when target `I` receives
//! `hello {seq}` it relays `hello {seq+1}` to target `(I+1) % N`. The run
//! stops after K sends (token `hello 0` … `hello {K-1}`): the target
//! holding the last send does not relay — it declares the ring complete
//! and the harness shuts the cluster down. Induction: send `s` goes
//! `roundrobin{s % N}` → `roundrobin{(s+1) % N}`, so the ring laps every
//! N sends.
//!
//! Relays are **tells**: a hop awaits only the receiving node's `Ack`
//! (accepted after activation, R-PLC-12) — `dispatch` answers before the
//! handler runs, so relay handlers never nest across the whole ring. The
//! token carries its send number, so per-hop progress needs no shared
//! state; the shared counters only aggregate the summary. Delivery is
//! at-least-once, but on a loopback link Acks cannot be lost, so exactly
//! one token circulates (duplicates would fork the ring — each copy still
//! terminates at `seq == K-1` by the payload check).
//!
//! Everything runs in one process: by default a single stub-backed node
//! over the in-process loopback transport, like `ping`; `--backend
//! memory|postgresql|cassandra [--nodes N]` runs a real cluster over
//! loopback TCP (cluster.rs), each relay living on the node whose view
//! hosts its target and relaying through **that node's** client. Every
//! output line annotates the endpoint target ids with the `name@boot_id`
//! of their hosting node (sender: the relaying node; receiver: the owner
//! per that node's routing view).

use std::{
    process::ExitCode,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use clap::Args;
use clustard::{ClusterNode, Config, Factory, MsgCtx, Target, TargetId};

use crate::cluster::{self, Cluster, ClusterOpts};

/// The token payload word: a token is `hello {seq}`.
const HELLO: &str = "hello";
/// Ring target id prefix: target `n` is `roundrobin{n}`.
const TARGET_PREFIX: &str = "roundrobin";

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
    /// backend and node-count options (`--backend`, `--nodes`, `--db-*`)
    #[command(flatten)]
    cluster: ClusterOpts,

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

/// One ring relay: the `Target` handler of `roundrobin{index}`, on the
/// node whose view hosts that target. On `hello {seq}` it relays
/// `hello {seq+1}` to `(index + 1) % N` — unless `seq` is the last send,
/// which completes the run. Output lines carry each endpoint's target id
/// annotated with the `name@boot_id` of the hosting node (sender: this
/// node; receiver: the owner per this node's routing view).
struct Relay {
    index: usize,
    /// This target's own id — the relay sends **as** the target that
    /// received the token (view placement hosts it here: R-ID-4).
    id: TargetId,
    run: Arc<RingRun>,
    /// The hosting node, set by the node's factory between start and the
    /// kick: relays can only send once activated, and activation is
    /// caused by the first token — which cannot arrive before the kick.
    /// Gives the relay its own `client()`, its identity for the trace
    /// lines, and the routing view for the receiver's owner.
    node: Arc<OnceLock<Arc<ClusterNode>>>,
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
        let Some(node) = self.node.get() else {
            eprintln!(
                "{TARGET_PREFIX}{}: relay ran before the node was attached",
                self.index
            );
            self.run.fail();
            return;
        };
        let from_node = node.identity().to_string();
        if seq + 1 >= self.run.count {
            println!(
                "seq {seq:>w$}  {TARGET_PREFIX}{}({from_node}): last token delivered, ring complete",
                self.index,
                w = self.run.width
            );
            self.run.done.notify_one();
            return;
        }
        let next = (self.index + 1) % self.run.targets;
        let next_target = roundrobin_target(next);
        let next_seq = seq + 1;
        // Read the routing view *before* the timer: the measured hop
        // stays undistorted, and this is the view the tell routes by.
        let to_node = cluster::owner_id(node, &next_target).await;
        let started = Instant::now();
        match node
            .client()
            .tell(&self.id, next_target, hello_payload(next_seq))
            .await
        {
            Ok(()) => {
                self.run.sent.fetch_add(1, Ordering::SeqCst);
                println!(
                    "send {next_seq:>w$}  {TARGET_PREFIX}{i}({from_node}) → {TARGET_PREFIX}{next}({to_node}): {HELLO} acked in {:.3} ms",
                    started.elapsed().as_secs_f64() * 1e3,
                    i = self.index,
                    w = self.run.width
                );
            }
            Err(err) => {
                eprintln!(
                    "send {next_seq:>w$}  {TARGET_PREFIX}{i}({from_node}) → {TARGET_PREFIX}{next}({to_node}): no Ack: {err}",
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

/// Create-or-refuse factory for **one node**: activates exactly
/// `roundrobin0`..`roundrobin{N-1}` and refuses every other shape
/// (DESIGN § 3.1). The `node` slot carries *this node* — a relay may
/// only send as its target while the hosting node's view hosts it
/// (R-ID-4) and traces carry its identity, so every node gets its own
/// factory and [`attach`](Self::attach) fills the slot after the start,
/// before the kick.
struct RingFactory {
    run: Arc<RingRun>,
    node: Arc<OnceLock<Arc<ClusterNode>>>,
}

impl RingFactory {
    fn new(run: Arc<RingRun>) -> Self {
        Self {
            run,
            node: Arc::new(OnceLock::new()),
        }
    }

    /// Attach `node` for the relays this factory activates.
    fn attach(&self, node: &Arc<ClusterNode>) {
        self.node.set(Arc::clone(node)).ok();
    }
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
            node: Arc::clone(&self.node),
        }))
    }
}

/// Kick the ring: send 0, `roundrobin0` → `roundrobin{1 % N}` (N = 1 is
/// the self-loop `roundrobin0` → `roundrobin0`), sent from the node that
/// hosts `roundrobin0`; both endpoint ids are annotated with their
/// hosting node's `name@boot_id`.
async fn kick(node: &ClusterNode, run: &RingRun) -> bool {
    let next = 1 % run.targets;
    let next_target = roundrobin_target(next);
    let from_node = node.identity().to_string();
    let to_node = cluster::owner_id(node, &next_target).await;
    let started = Instant::now();
    match node
        .client()
        .tell(&roundrobin_target(0), next_target, hello_payload(0))
        .await
    {
        Ok(()) => {
            run.sent.fetch_add(1, Ordering::SeqCst);
            println!(
                "send {seq:>w$}  {TARGET_PREFIX}0({from_node}) → {TARGET_PREFIX}{next}({to_node}): {HELLO} acked in {:.3} ms",
                started.elapsed().as_secs_f64() * 1e3,
                seq = 0u64,
                w = run.width
            );
            true
        }
        Err(err) => {
            eprintln!(
                "send {seq:>w$}  {TARGET_PREFIX}0({from_node}) → {TARGET_PREFIX}{next}({to_node}): no Ack: {err}",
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

    let node_count = match cluster::plan(&args.cluster) {
        Ok(count) => count,
        Err(err) => {
            eprintln!("--nodes: {err}");
            return ExitCode::FAILURE;
        }
    };
    let run = Arc::new(RingRun {
        targets: args.targets,
        count: args.count,
        width: args.count.ilog10() as usize + 1,
        sent: AtomicU64::new(0),
        failed: AtomicU64::new(0),
        done: tokio::sync::Notify::new(),
    });

    // One factory per node — each relay relays through its own node's
    // client (R-ID-4), so the concrete handles stay here to attach.
    let factories: Vec<Arc<RingFactory>> = (0..node_count)
        .map(|_| Arc::new(RingFactory::new(Arc::clone(&run))))
        .collect();
    let cluster = match Cluster::start(
        "roundrobin-node",
        &args.cluster,
        factories
            .iter()
            .map(|factory| Arc::clone(factory) as Arc<dyn Factory>)
            .collect(),
        config,
    )
    .await
    {
        Ok(cluster) => cluster,
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::FAILURE;
        }
    };
    tracing::info!(
        targets = args.targets,
        count = args.count,
        nodes = node_count,
        "cluster started"
    );

    // Must precede the kick: the first token activates `roundrobin1`,
    // whose relay is built from its node.
    for (factory, node) in factories.iter().zip(&cluster.nodes) {
        factory.attach(node);
    }

    // The kick sends as `roundrobin0`, so it runs on the node whose
    // view hosts that target (R-ID-4). Kick, then wait for the ring to
    // run out (last token delivered) or break (a failed hop ends the
    // run early — the single token is gone). The deadline only guards a
    // lost token: every hop is Acked under `--timeout`, so a live chain
    // always ends within K timeouts.
    let Some(host) = cluster::host_of(&cluster.nodes, &roundrobin_target(0)).await else {
        eprintln!("no node's view places {TARGET_PREFIX}0 on itself");
        cluster.shutdown().await;
        return ExitCode::FAILURE;
    };
    if kick(&host, &run).await {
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

    cluster.shutdown().await;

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
