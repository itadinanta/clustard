//! `ping` — the `benchmark` harness's ask/tell spike
//! (SPECIFICATION.md + DESIGN.md in this directory).
//!
//! N named ping listeners (`pingee0`..`pingee{N-1}`) answer `"ping"` asks with
//! `"pong"`; M pingers ping a random listener per tick and log the
//! round-trip latency. By default pingers send as **named** targets
//! `pinger0`..`pinger{M-1}`, claimed by view placement (validating the
//! R-ID-4 domain-id `from` check and replies routed back to a placed
//! `from` id); `--ephemeral` opts back into per-pinger ephemeral reply
//! ids allocated via `ClusterNode::allocate` (DESIGN § 3.1). Everything
//! runs in one process: by default a single stub-backed node over the
//! in-process loopback transport; `--backend memory|postgresql|cassandra
//! [--nodes N]` runs a real cluster over loopback TCP (cluster.rs) and
//! each pinger runs on the node its view places its id on — the
//! placement sharding named mode exists to exercise.

use std::{
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use clap::Args;
use clustard::{ClusterNode, Config, EphemeralTarget, Factory, MsgCtx, Target, TargetId};
use rand::{RngExt as _, SeedableRng as _};

use crate::cluster::{self, Cluster, ClusterOpts};

/// The ask payload the listeners answer to.
const PING: &str = "ping";
/// The ask's answer.
const PONG: &str = "pong";
/// The wire form of [`PING`].
const PING_BYTES: &[u8] = PING.as_bytes();
/// The wire form of [`PONG`].
const PONG_BYTES: &[u8] = PONG.as_bytes();
/// Listener id prefix: listener `n` is `pingee{n}`, distinct from the
/// [`PING`] payload word.
const LISTENER_PREFIX: &str = "pingee";
/// Named-mode pinger id prefix: pinger `m` sends as `pinger{m}`.
const PINGER_PREFIX: &str = "pinger";

/// Listener id `pingee{index}`.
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
    /// backend and node-count options (`--backend`, `--nodes`, `--db-*`)
    #[command(flatten)]
    cluster: ClusterOpts,

    /// number of named listeners: pingee0..pingee{N-1}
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
/// answer is routed back to the requesting `from` id by ordinary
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
/// `pingee0`..`pingee{N-1}` and refuses every other shape (DESIGN § 3.1 —
/// foreign-shaped ids, including ephemeral ones, must not create state).
/// The named pingers' `pingerX` shape is refused on purpose: a pinger is a
/// send-only identity — answers routed back to it correlate in the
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
            tracing::debug!(target = ?target, "factory refuses listener index out of range");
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
/// latency (stdout) or the failure (stderr), under the pinger's label,
/// with each endpoint's target id annotated by the `name@boot_id` of
/// the node hosting it (sender: this node; receiver: the owner per this
/// node's routing view).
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

    let from_node = node.identity().to_string();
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
        // Read the routing view *before* the timer: the measured
        // round trip stays undistorted, and this is the view the send
        // routes by.
        let to_node = cluster::owner_id(&node, &target).await;
        let endpoint = format!("{label}({from_node}) → {LISTENER_PREFIX}{target_index}({to_node})");
        let started = Instant::now();
        match client
            .ask_with(&from, target, PING_BYTES.to_vec())
            .timeout(opts.timeout)
            .await
        {
            Ok(pong) if pong == PONG_BYTES => println!(
                "seq {seq:>3}  {endpoint}: {PONG} in {:.3} ms",
                started.elapsed().as_secs_f64() * 1e3
            ),
            Ok(other) => {
                eprintln!("seq {seq:>3}  {endpoint}: unexpected reply {other:?}, expected {PONG}");
                failed.fetch_add(1, Ordering::Relaxed);
            }
            Err(err) => {
                eprintln!("seq {seq:>3}  {endpoint}: no {PONG}: {err}");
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

    let node_count = match cluster::plan(&args.cluster) {
        Ok(count) => count,
        Err(err) => {
            eprintln!("--nodes: {err}");
            return ExitCode::FAILURE;
        }
    };
    let factories: Vec<Arc<dyn Factory>> = (0..node_count)
        .map(|_| {
            Arc::new(PingFactory {
                listeners: args.listeners,
            }) as Arc<dyn Factory>
        })
        .collect();
    let cluster = match Cluster::start("ping-node", &args.cluster, factories, config).await {
        Ok(cluster) => cluster,
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::FAILURE;
        }
    };
    let nodes = &cluster.nodes;

    // The pingers' `from` identities: named `pingerX` ids claimed by
    // placement (default), or allocated ephemeral ids (`--ephemeral`).
    // Each pinger runs on the node that hosts its id (R-ID-4): the
    // single-node view claims all of them, a multi-node run shards them
    // by HRW; ephemeral pingers round-robin over the nodes (every
    // allocated id is placed on its allocating node by construction,
    // § 3.1).
    let pingers: Vec<(Arc<ClusterNode>, Pinger)> = if args.ephemeral {
        let mut pingers = Vec::with_capacity(args.senders);
        for index in 0..args.senders {
            let node = Arc::clone(&nodes[index % nodes.len()]);
            match node.allocate().await {
                Ok(reply) => {
                    // The ephemeral id is binary; print it once per
                    // pinger (the per-ping lines use the `sender N`
                    // alias + node identity to stay readable).
                    println!(
                        "sender {index} ({}): ephemeral reply id {:?}",
                        node.identity(),
                        reply.id
                    );
                    tracing::info!(sender = index, reply = ?reply.id, node = %node.identity(), "ephemeral reply id allocated");
                    pingers.push((
                        node,
                        Pinger {
                            label: format!("sender {index}"),
                            from: reply.id.clone(),
                            _reply: Some(reply),
                        },
                    ));
                }
                Err(err) => {
                    eprintln!("sender {index}: allocate failed: {err}");
                    cluster.shutdown().await;
                    return ExitCode::FAILURE;
                }
            }
        }
        pingers
    } else {
        // Named pingers: a node may send as a domain id only while its
        // view places it there — the same placement test the client's
        // `from`-hosting pre-flight applies (R-ID-4), so `host_of`
        // picks each pinger's home node.
        let mut pingers = Vec::with_capacity(args.senders);
        for index in 0..args.senders {
            let id = pinger_target(index);
            let Some(node) = cluster::host_of(nodes, &id).await else {
                eprintln!("no node's view places pinger id {PINGER_PREFIX}{index} on itself");
                cluster.shutdown().await;
                return ExitCode::FAILURE;
            };
            let label = format!("{PINGER_PREFIX}{index}");
            tracing::info!(
                pinger = %label,
                node = %node.identity(),
                "named pinger claimed by view placement"
            );
            pingers.push((
                node,
                Pinger {
                    label,
                    from: id,
                    _reply: None,
                },
            ));
        }
        tracing::info!(
            senders = args.senders,
            members = nodes.len(),
            "named pingers claimed by view placement"
        );
        pingers
    };

    let sent = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let mut tasks = tokio::task::JoinSet::new();
    for (node, pinger) in pingers {
        tasks.spawn(run_pinger(
            node,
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

    cluster.shutdown().await;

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
