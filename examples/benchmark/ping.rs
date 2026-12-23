//! `ping` — the `benchmark` harness's single-node ask/tell spike
//! (SPECIFICATION.md + DESIGN.md in this directory).
//!
//! N named ping listeners (`ping0`..`ping{N-1}`) answer `"ping"` asks with
//! `"pong"`; M pingers ping a random listener per tick and log the
//! round-trip latency. By default pingers send as **named** targets
//! `pinger0`..`pinger{M-1}`, claimed by view placement (all of them on this
//! single node — validating the R-ID-4 domain-id `from` check and replies
//! routed back to a placed `from` id, the mechanic a multi-node run
//! shards by HRW). `--ephemeral` opts back into per-pinger ephemeral
//! reply ids allocated via `ClusterNode::allocate` (DESIGN § 3.1).
//! Everything runs in one process over the in-process loopback transport
//! with the [`StubStore`] pair.

use std::{
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use clap::Args;
use clustard::{
    ClusterNode, Config, EphemeralTarget, Factory, LeaseStore, MembershipStore, MsgCtx,
    NodeIdentity, StubStore, Target, TargetId,
};
use rand::{RngExt as _, SeedableRng as _};

/// The ask payload the listeners answer to.
const PING: &str = "ping";
/// The ask response.
const PONG: &str = "pong";
/// The wire form of [`PING`].
const PING_BYTES: &[u8] = PING.as_bytes();
/// The wire form of [`PONG`].
const PONG_BYTES: &[u8] = PONG.as_bytes();
/// Listener id prefix: listener `n` is `ping{n}`. Shares its word with the
/// payload by coincidence of the spike, not by protocol — distinct consts.
const LISTENER_PREFIX: &str = "ping";
/// Named-mode pinger id prefix: pinger `m` sends as `pinger{m}`.
const PINGER_PREFIX: &str = "pinger";

/// The loopback carrier ignores the address; the stub store only stamps it
/// into the membership row.
const LOOPBACK_ADDR: &str = "loopback";

/// Listener id `ping{index}`.
fn ping_target(index: usize) -> TargetId {
    TargetId::new(format!("{LISTENER_PREFIX}{index}").into_bytes())
}

/// Named-mode pinger id `pinger{index}` — a domain id claimed by view
/// placement (R-ID-4), never allocated.
fn pinger_target(index: usize) -> TargetId {
    TargetId::new(format!("{PINGER_PREFIX}{index}").into_bytes())
}

/// Options for the `ping` subcommand.
#[derive(Args, Debug)]
pub(super) struct PingArgs {
    /// number of named listeners: ping0..ping{N-1}
    #[arg(short = 'n', long, default_value_t = 10)]
    listeners: usize,

    /// number of pingers (senders): named pinger0..pinger{M-1} by default
    #[arg(short = 'm', long, default_value_t = 1)]
    senders: usize,

    /// send from ephemeral reply ids (one `ClusterNode::allocate` per
    /// pinger, held for the run) instead of the default named pingers
    #[arg(long)]
    ephemeral: bool,

    /// seconds between pings per sender
    #[arg(short, long, default_value_t = 1.0, value_name = "SECS")]
    interval: f64,

    /// total pings sent across all senders before terminating
    #[arg(short = 'k', long, default_value_t = 10, value_name = "K")]
    count: u64,

    /// per-ask pong deadline in seconds
    #[arg(long, default_value_t = 2.0, value_name = "SECS")]
    timeout: f64,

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

/// One named ping listener: the `Target` handler of its target. The ask
/// response is routed back to the requesting `from` id by ordinary
/// placement (DESIGN § 7) — replying to the sender is just returning.
struct PingListener {
    name: String,
    handled: AtomicU64,
}

#[async_trait::async_trait]
impl Target for PingListener {
    async fn tell(self: Arc<Self>, _ctx: MsgCtx, payload: Vec<u8>) {
        // Tells have no reply path; the spec's reply-to-sender is the ask
        // path, so a tell is counted and logged only.
        let n = self.handled.fetch_add(1, Ordering::Relaxed) + 1;
        tracing::debug!(listener = %self.name, handled = n, len = payload.len(), "tell");
    }

    async fn ask(self: Arc<Self>, _ctx: MsgCtx, payload: Vec<u8>) -> Result<Vec<u8>, Vec<u8>> {
        if payload == PING_BYTES {
            let n = self.handled.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::debug!(listener = %self.name, handled = n, "{PING} → {PONG}");
            Ok(PONG_BYTES.to_vec())
        } else {
            let got = String::from_utf8_lossy(&payload);
            Err(format!("{}: expected {PING}, got {got:?}", self.name).into_bytes())
        }
    }
}

/// Create-or-refuse factory: activates exactly the targets
/// `ping0`..`ping{N-1}` and refuses every other shape (DESIGN § 3.1 —
/// foreign-shaped ids, including ephemeral ones, must not create state).
/// The named pingers' `pingerX` shape is refused on purpose: a pinger is a
/// send-only identity — responses routed back to it correlate in the
/// requester's pending-ask table and never dispatch to a mailbox, so
/// there is nothing to activate.
struct PingFactory {
    listeners: usize,
}

#[async_trait::async_trait]
impl Factory for PingFactory {
    async fn activate(&self, target: TargetId) -> Option<Arc<dyn Target>> {
        let name = std::str::from_utf8(target.as_bytes()).ok()?;
        let index: usize = name.strip_prefix(LISTENER_PREFIX)?.parse().ok()?;
        if index >= self.listeners {
            tracing::debug!(target = ?target, "factory refuses ping index out of range");
            return None;
        }
        tracing::info!(listener = %name, "activating ping listener");
        Some(Arc::new(PingListener {
            name: name.to_owned(),
            handled: AtomicU64::new(0),
        }))
    }
}

/// A pinger's send identity. Named mode (the default) carries the built
/// domain id `pinger{index}` — valid as a `from` party exactly while the
/// node's view places it here (R-ID-4), nothing to hold. Ephemeral mode
/// carries the allocated handle for the pinger's whole run (DESIGN § 3.1
/// RAII).
struct Pinger {
    /// stdout/stderr label: `pinger{index}` (named) or `sender {index}`
    /// (ephemeral).
    label: String,
    /// The `from` party of every ask this pinger sends.
    from: TargetId,
    /// Ephemeral-mode reply id handle; `None` for named pingers. Dropping
    /// it unregisters the id (§ 3.1) — it lives as long as the task.
    _reply: Option<EphemeralTarget>,
}

/// Per-pinger settings, moved into the pinger task.
struct PingerOpts {
    pinger: Pinger,
    listeners: usize,
    interval: Duration,
    count: u64,
    timeout: Duration,
}

/// One pinger: ping a random listener per tick and log the round-trip
/// latency (stdout) or the failure (stderr), under the pinger's label.
async fn run_pinger(
    node: Arc<ClusterNode>,
    opts: PingerOpts,
    sent: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
) {
    // `_reply` stays bound until the fn ends: the ephemeral id's RAII
    // lifetime is the pinger's whole run (§ 3.1).
    let Pinger {
        label,
        from,
        _reply,
    } = opts.pinger;

    let client = node.client();
    let mut ticker = tokio::time::interval(opts.interval);
    // SmallRng (Send): seeded from the thread entropy at task start.
    let mut rng = rand::rngs::SmallRng::from_rng(&mut rand::rng());
    loop {
        ticker.tick().await;
        let seq = sent.fetch_add(1, Ordering::SeqCst);
        if seq >= opts.count {
            break;
        }
        let target_index: usize = rng.random_range(0..opts.listeners);
        let target = ping_target(target_index);
        let started = Instant::now();
        match client
            .ask_with(&from, target, PING_BYTES.to_vec())
            .timeout(opts.timeout)
            .await
        {
            Ok(pong) if pong == PONG_BYTES => println!(
                "seq {seq:>3}  {label} → {LISTENER_PREFIX}{target_index}: {PONG} in {:.3} ms",
                started.elapsed().as_secs_f64() * 1e3
            ),
            Ok(other) => {
                eprintln!(
                    "seq {seq:>3}  {label} → {LISTENER_PREFIX}{target_index}: unexpected reply {other:?}, expected {PONG}"
                );
                failed.fetch_add(1, Ordering::Relaxed);
            }
            Err(err) => {
                eprintln!(
                    "seq {seq:>3}  {label} → {LISTENER_PREFIX}{target_index}: no {PONG}: {err}"
                );
                failed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// Entry point for the `ping` subcommand (called from `main`).
pub(super) async fn run(args: PingArgs) -> ExitCode {
    if args.listeners == 0 || args.senders == 0 || args.count == 0 {
        eprintln!("need at least one listener, one sender and one ping");
        return ExitCode::FAILURE;
    }

    let timeout = Duration::from_secs_f64(args.timeout);
    let base = Config::default();
    let config = Config {
        ask_timeout: timeout,
        // § 12 validation requires ask_timeout ≥ activation_timeout.
        activation_timeout: (timeout / 2).min(Duration::from_secs(1)),
        // Measurement knobs (LATENCY.md suspect table): each flag overrides
        // one init-time tunable; unset keeps the library default.
        view_refresh_backoff: args
            .backoff_ms
            .map_or(base.view_refresh_backoff, Duration::from_millis),
        peer_queue_frames: args.queue_frames.unwrap_or(base.peer_queue_frames),
        send_attempts: args.attempts.unwrap_or(base.send_attempts),
        local_bypass: !args.no_local_bypass,
        ..base
    };

    let store = Arc::new(StubStore::new(LOOPBACK_ADDR));
    let membership: Arc<dyn MembershipStore> = store.clone();
    let leases: Arc<dyn LeaseStore> = store;
    let node = match ClusterNode::builder()
        .identity(NodeIdentity::new("ping-node"))
        .advertise_addr(LOOPBACK_ADDR)
        .stores(membership, leases)
        .factory(Arc::new(PingFactory {
            listeners: args.listeners,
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
    tracing::info!(node = %node.identity(), "node started");

    // The pingers' `from` identities: named `pingerX` ids claimed by
    // placement (default), or allocated ephemeral ids (`--ephemeral`).
    let pingers: Vec<Pinger> = if args.ephemeral {
        let mut pingers = Vec::with_capacity(args.senders);
        for index in 0..args.senders {
            match node.allocate().await {
                Ok(reply) => {
                    tracing::info!(sender = index, reply = ?reply.id, "ephemeral reply id allocated");
                    pingers.push(Pinger {
                        label: format!("sender {index}"),
                        from: reply.id.clone(),
                        _reply: Some(reply),
                    });
                }
                Err(err) => {
                    eprintln!("sender {index}: allocate failed: {err}");
                    node.shutdown().await;
                    return ExitCode::FAILURE;
                }
            }
        }
        pingers
    } else {
        // Named pingers: this node claims exactly the `pingerX` ids its
        // view places on it — the same placement test the client's
        // `from`-hosting pre-flight applies (R-ID-4). The single-node
        // stub view claims all of them; a multi-node run shards them by
        // HRW and each node serves only its subset.
        let view = node.view().await;
        let me = node.identity();
        let mut pingers = Vec::with_capacity(args.senders);
        for index in 0..args.senders {
            let id = pinger_target(index);
            if view
                .owner(&id)
                .is_some_and(|owner| owner.node_id == me.node_id())
            {
                pingers.push(Pinger {
                    label: format!("{PINGER_PREFIX}{index}"),
                    from: id,
                    _reply: None,
                });
            } else {
                tracing::debug!(pinger = ?id, "not placed on this node; pinger not started");
            }
        }
        tracing::info!(
            claimed = pingers.len(),
            senders = args.senders,
            members = view.len(),
            "named pingers claimed by view placement"
        );
        if pingers.is_empty() {
            eprintln!("no named pinger id is placed on this node by the current view");
            node.shutdown().await;
            return ExitCode::FAILURE;
        }
        pingers
    };

    let sent = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let mut tasks = tokio::task::JoinSet::new();
    for pinger in pingers {
        tasks.spawn(run_pinger(
            Arc::clone(&node),
            PingerOpts {
                pinger,
                listeners: args.listeners,
                interval: Duration::from_secs_f64(args.interval),
                count: args.count,
                timeout,
            },
            Arc::clone(&sent),
            Arc::clone(&failed),
        ));
    }
    while let Some(joined) = tasks.join_next().await {
        if let Err(err) = joined {
            eprintln!("pinger task failed: {err}");
            failed.fetch_add(1, Ordering::Relaxed);
        }
    }

    node.shutdown().await;

    // Sends are exactly the distinct seq values below `count`.
    let pings = sent.load(Ordering::Relaxed).min(args.count);
    let failed = failed.load(Ordering::Relaxed);
    println!("{pings} pings sent, {failed} failed");
    if failed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
