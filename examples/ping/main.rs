//! `ping` — single-node ask/tell spike for clustard (SPECIFICATION.md +
//! DESIGN.md in this directory).
//!
//! N named ping listeners (`ping0`..`ping{N-1}`) answer `"ping"` asks with
//! `"pong"`; M ephemeral senders ping a random listener per tick and log
//! the round-trip latency. Everything runs in one process over the
//! in-process loopback transport with the [`StubStore`] pair.

use std::{
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use clap::Parser;
use clustard::{
    ClusterNode, Config, EphemeralTarget, Factory, LeaseStore, MembershipStore, MsgCtx,
    NodeIdentity, StubStore, Target, TargetId,
};
use rand::{RngExt as _, SeedableRng as _};

/// The ask payload the listeners answer to.
const PING: &[u8] = b"ping";
/// The ask response.
const PONG: &[u8] = b"pong";
/// The loopback carrier ignores the address; the stub store only stamps it
/// into the membership row.
const LOOPBACK_ADDR: &str = "loopback";

fn ping_target(index: usize) -> TargetId {
    TargetId::new(format!("ping{index}").into_bytes())
}

#[derive(Parser, Debug)]
#[command(
    name = "ping",
    about = "clustard spike: ping/pong ask/tell between targets on one node"
)]
struct Args {
    /// number of named listeners: ping0..ping{N-1}
    #[arg(short = 'n', long, default_value_t = 10)]
    listeners: usize,

    /// number of ephemeral senders
    #[arg(short = 'm', long, default_value_t = 1)]
    senders: usize,

    /// seconds between pings per sender
    #[arg(short, long, default_value_t = 1.0, value_name = "SECS")]
    interval: f64,

    /// total pings sent across all senders before terminating
    #[arg(short = 'k', long, default_value_t = 10, value_name = "K")]
    count: u64,

    /// per-ask pong deadline in seconds
    #[arg(long, default_value_t = 2.0, value_name = "SECS")]
    timeout: f64,

    /// clustard internal logging: none = warn, -v = info, -vv = debug, -vvv = trace
    #[arg(short, long, action = clap::ArgAction::Count)]
    verbose: u8,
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
        if payload == PING {
            let n = self.handled.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::debug!(listener = %self.name, handled = n, "ping → pong");
            Ok(PONG.to_vec())
        } else {
            let got = String::from_utf8_lossy(&payload);
            Err(format!("{}: expected ping, got {got:?}", self.name).into_bytes())
        }
    }
}

/// Create-or-refuse factory: activates exactly the targets
/// `ping0`..`ping{N-1}` and refuses every other shape (DESIGN § 3.1 —
/// foreign-shaped ids, including ephemeral ones, must not create state).
struct PingFactory {
    listeners: usize,
}

#[async_trait::async_trait]
impl Factory for PingFactory {
    async fn activate(&self, target: TargetId) -> Option<Arc<dyn Target>> {
        let name = std::str::from_utf8(target.as_bytes()).ok()?;
        let index: usize = name.strip_prefix("ping")?.parse().ok()?;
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

/// Per-sender settings, moved into the sender task.
struct SenderOpts {
    index: usize,
    listeners: usize,
    interval: Duration,
    count: u64,
    timeout: Duration,
}

/// One ephemeral sender: allocate the reply id once (RAII for the whole
/// run, DESIGN § 3.1), then ping a random listener per tick and log the
/// round-trip latency (stdout) or the failure (stderr).
async fn run_sender(
    node: Arc<ClusterNode>,
    opts: SenderOpts,
    sent: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
) {
    let reply: EphemeralTarget = match node.allocate().await {
        Ok(reply) => reply,
        Err(err) => {
            eprintln!("sender {}: allocate failed: {err}", opts.index);
            failed.fetch_add(1, Ordering::Relaxed);
            return;
        }
    };
    tracing::info!(sender = opts.index, reply = ?reply.id, "ephemeral reply id allocated");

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
            .ask_with(&reply.id, target, PING.to_vec())
            .timeout(opts.timeout)
            .await
        {
            Ok(pong) if pong == PONG => println!(
                "seq {seq:>3}  sender {} → ping{target_index}: pong in {:.3} ms",
                opts.index,
                started.elapsed().as_secs_f64() * 1e3
            ),
            Ok(other) => {
                eprintln!(
                    "seq {seq:>3}  sender {} → ping{target_index}: unexpected reply {other:?}, expected pong",
                    opts.index
                );
                failed.fetch_add(1, Ordering::Relaxed);
            }
            Err(err) => {
                eprintln!(
                    "seq {seq:>3}  sender {} → ping{target_index}: no pong: {err}",
                    opts.index
                );
                failed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    // The `reply` handle drops here: RAII unregister (DESIGN § 3.1).
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    if args.listeners == 0 || args.senders == 0 || args.count == 0 {
        eprintln!("need at least one listener, one sender and one ping");
        return ExitCode::FAILURE;
    }
    init_tracing(args.verbose);

    let timeout = Duration::from_secs_f64(args.timeout);
    let config = Config {
        ask_timeout: timeout,
        // § 12 validation requires ask_timeout ≥ activation_timeout.
        activation_timeout: (timeout / 2).min(Duration::from_secs(1)),
        ..Config::default()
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

    let sent = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..args.senders {
        tasks.spawn(run_sender(
            Arc::clone(&node),
            SenderOpts {
                index,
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
            eprintln!("sender task failed: {err}");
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

/// `stderr` tracing at the requested verbosity; library internals stay
/// silent without it.
fn init_tracing(verbose: u8) {
    let level = match verbose {
        0 => tracing::Level::WARN,
        1 => tracing::Level::INFO,
        2 => tracing::Level::DEBUG,
        _ => tracing::Level::TRACE,
    };
    tracing_subscriber::fmt()
        .with_max_level(level)
        .with_writer(std::io::stderr)
        .init();
}
