//! Three-node fabric scenarios on the replicated backend
//! (`ReplicatedStore`, foca SWIM over loopback TCP) — the
//! always-running twin of `tests/fabric_memory.rs`: the `benchmark`
//! example's `ping` (named and ephemeral reply ids) and `roundrobin`
//! behaviors as assertions (R-TST-3), plus the churn cases the § 21
//! posture allows: a **gracefully departed** node's targets reroute
//! once its leave announcement shrinks the survivors' views, and a
//! stale-view ask survives its NACK/refusal via retry after the view
//! refresh (R-MSG-4).
//!
//! The silent-crash + store-TTL expiry case of the memory suite has no
//! handle to pull here: there is no heartbeat to kill — membership is
//! SWIM's alone, and an in-process node cannot stop answering probes
//! without process death. Suspicion-window removal is foca's own
//! tested logic (upstream suite); here departure is the graceful
//! `leave` path (DESIGN § 21.6 records this test-scope note).
//!
//! Real clock (no `start_paused`): the same budgets as the Postgres
//! suite, with the gossip timing tuned fast (sub-second probes).

#![cfg(feature = "replicated")]

mod common;

use std::{
    sync::{Arc, Mutex as StdMutex, atomic::AtomicBool, atomic::Ordering},
    time::Duration,
};

use async_trait::async_trait;
use clustard::{
    ClusterNode, ClusterView, Config, Epoch, Factory, LeaseStore, Member, MembershipStore,
    NodeIdentity, ReplicatedConfig, ReplicatedStore, SeedResolver, TargetId,
};
use common::{
    PING_BYTES, PONG_BYTES, PingFactory, PingStats, RingFactory, RingRun, ephemeral_pinger,
    host_of, kick, named_pinger, ping_target, pinger_target, roundrobin_target, run_pinger,
    test_config, wait_for_cluster,
};
use tokio::net::TcpListener;

const NODE_NAMES: [&str; 3] = ["node-1", "node-2", "node-3"];
/// The departing node (index 2).
const DEPARTED: &str = "node-3";
/// The survivor that ends up hosting the moved ids (index 0).
const SURVIVOR: &str = "node-1";

// ---------------------------------------------------------------------------
// Frozen-view store handle (the stale-view premise seam)
// ---------------------------------------------------------------------------

/// A [`ReplicatedStore`] handle that can freeze `members()` at the last
/// live snapshot — the deterministic stale-view premise of the NACK
/// test (the gossip engine keeps running; only this handle's reads are
/// held). All other calls delegate unchanged.
#[derive(Clone)]
struct ViewHold {
    inner: Arc<ReplicatedStore>,
    frozen: Arc<AtomicBool>,
    last_seen: Arc<StdMutex<Option<Vec<Member>>>>,
}

impl ViewHold {
    fn new(inner: Arc<ReplicatedStore>) -> Self {
        Self {
            inner,
            frozen: Arc::new(AtomicBool::new(false)),
            last_seen: Arc::new(StdMutex::new(None)),
        }
    }

    fn freeze_views(&self) {
        self.frozen.store(true, Ordering::Relaxed);
    }

    fn thaw_views(&self) {
        self.frozen.store(false, Ordering::Relaxed);
    }
}

#[async_trait]
impl MembershipStore for ViewHold {
    async fn heartbeat(&self, me: &NodeIdentity, ttl: Duration) -> clustard::Result<()> {
        self.inner.heartbeat(me, ttl).await
    }

    async fn members(&self) -> clustard::Result<Vec<Member>> {
        let live = self.inner.members().await?;
        if self.frozen.load(Ordering::Relaxed) {
            return Ok(self
                .last_seen
                .lock()
                .expect("snapshot lock")
                .clone()
                .expect("views frozen before any live read"));
        }
        *self.last_seen.lock().expect("snapshot lock") = Some(live.clone());
        Ok(live)
    }

    async fn leave(&self, me: &NodeIdentity) -> clustard::Result<()> {
        self.inner.leave(me).await
    }
}

#[async_trait]
impl LeaseStore for ViewHold {
    async fn try_acquire(
        &self,
        target: &TargetId,
        me: &NodeIdentity,
        ttl: Duration,
    ) -> clustard::Result<Option<Epoch>> {
        self.inner.try_acquire(target, me, ttl).await
    }

    async fn renew(
        &self,
        me: &NodeIdentity,
        targets: &[TargetId],
        ttl: Duration,
    ) -> clustard::Result<Vec<TargetId>> {
        self.inner.renew(me, targets, ttl).await
    }

    async fn release(&self, target: &TargetId, me: &NodeIdentity) -> clustard::Result<()> {
        self.inner.release(target, me).await
    }

    async fn release_all(&self, me: &NodeIdentity) -> clustard::Result<()> {
        self.inner.release_all(me).await
    }
}

// ---------------------------------------------------------------------------
// trio harness
// ---------------------------------------------------------------------------

/// Seeds resolve verbatim (numeric loopback addresses; no DNS).
struct AddrResolver;

impl SeedResolver for AddrResolver {
    fn resolve(
        &self,
        seed: &str,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = clustard::Result<Vec<std::net::SocketAddr>>>
                + Send
                + 'static,
        >,
    > {
        let seed = seed.to_owned();
        Box::pin(async move {
            Ok(vec![seed.parse().map_err(|e| {
                clustard::Error::Config(format!("test seed {seed}: {e}"))
            })?])
        })
    }
}

/// Gossip timing: fast but validate()-clean (suspicion ≥ 2×interval).
fn gossip_cfg(seeds: Vec<String>, gossip_addr: std::net::SocketAddr) -> ReplicatedConfig {
    ReplicatedConfig {
        seeds,
        gossip_addr,
        seed_backoff: Duration::from_millis(100),
        seed_backoff_max: Duration::from_secs(1),
        swim_interval: Duration::from_millis(200),
        swim_indirect_probes: 0,
        swim_suspicion_timeout: Duration::from_millis(1_000),
        anti_entropy_interval: Duration::from_millis(500),
    }
}

/// Three started nodes over one gossip cluster: node-2 seeds on node-1,
/// node-3 seeds on node-2 (transitive discovery through the member
/// feed).
struct Fabric {
    nodes: Vec<Arc<ClusterNode>>,
    stores: Vec<ViewHold>,
}

impl Fabric {
    fn node(&self, name: &str) -> Arc<ClusterNode> {
        self.nodes
            .iter()
            .find(|n| n.identity().node_id() == name)
            .expect("node of the trio")
            .clone()
    }

    async fn shutdown(&self) {
        for node in &self.nodes {
            node.shutdown().await;
        }
    }
}

async fn start_trio(factories: [Arc<dyn Factory>; 3]) -> Fabric {
    start_trio_with_configs(factories, [test_config(); 3]).await
}

async fn start_trio_with_configs(factories: [Arc<dyn Factory>; 3], configs: [Config; 3]) -> Fabric {
    let mut stores = Vec::with_capacity(3);
    let mut nodes = Vec::with_capacity(3);
    // Resolved gossip addresses, filled as nodes bind: the seed chain
    // is 1 ← 2 ← 3, and nodes start in that order, so each node's
    // seed (its predecessor's gossip address) is known by the time it
    // binds. Gossip binds `:0` (kernel-assigned, no reserve-then-bind
    // race); the fabric port stays reserved-but-held until the node
    // listens on it (parallel tests must not steal it in between).
    let mut gossip_addrs: Vec<std::net::SocketAddr> = Vec::with_capacity(3);
    for ((name, factory), config) in NODE_NAMES.into_iter().zip(factories).zip(configs) {
        let index = NODE_NAMES.iter().position(|n| *n == name).expect("name");
        let seeds = match index {
            0 => Vec::new(),
            previous => vec![gossip_addrs[previous - 1].to_string()],
        };
        let held = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("reserve fabric port");
        let addr = format!(
            "127.0.0.1:{}",
            held.local_addr().expect("reserved addr").port()
        );
        let identity = NodeIdentity::with_boot_id(name, uuid::Uuid::now_v7(), addr.clone());
        let inner = ReplicatedStore::bind_with_resolver(
            &identity,
            gossip_cfg(seeds, "127.0.0.1:0".parse().expect("gossip addr")),
            Arc::new(AddrResolver),
        )
        .await
        .expect("bind replicated store");
        gossip_addrs.push(inner.gossip_addr());
        let store = ViewHold::new(inner);
        drop(held);
        let node = ClusterNode::builder()
            .identity(identity)
            .advertise_addr(addr)
            .stores(Arc::new(store.clone()) as Arc<dyn MembershipStore>, {
                // Same handle for both traits; `Arc::new` once, cloned.
                let leases: Arc<dyn LeaseStore> = Arc::new(store.clone());
                leases
            })
            .factory(factory)
            .config(config)
            .start()
            .await
            .expect("node start");
        stores.push(store);
        nodes.push(node);
    }
    wait_for_cluster(&nodes, 3, Duration::from_secs(30)).await;
    Fabric { nodes, stores }
}

/// Ask `target` on `node` (as itself — the view must place it here) and
/// require `pong`.
async fn expect_pong(node: &Arc<ClusterNode>, target: &TargetId) {
    let pong = node
        .client()
        .ask_with(target, target.clone(), PING_BYTES.to_vec())
        .await
        .expect("ask answered");
    assert_eq!(pong, PONG_BYTES);
}

/// Run until `node`'s view holds `want` members; panic after `budget`.
async fn wait_view_len(node: &Arc<ClusterNode>, want: usize, budget: Duration) {
    let started = std::time::Instant::now();
    loop {
        let len = node.view().await.len();
        if len == want {
            return;
        }
        assert!(
            started.elapsed() < budget,
            "view of {} never reached {want} members in {budget:?} (still {len})",
            node.identity().node_id(),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The ping listener index that HRW places on `owner_a` under view
/// `view_a` and on `owner_b` under view `view_b`.
fn ping_moved_between(
    view_a: &ClusterView,
    owner_a: &str,
    view_b: &ClusterView,
    owner_b: &str,
) -> usize {
    (0..64)
        .find(|index| {
            let target = ping_target(*index);
            view_a.owner(&target).map(|m| m.node_id.as_str()) == Some(owner_a)
                && view_b.owner(&target).map(|m| m.node_id.as_str()) == Some(owner_b)
        })
        .expect("a pingee placed on both owners across the two views")
}

/// The pinger index HRW places on `owner` in **both** views: a `from`
/// the sender may use while stale and after the refresh (R-ID-4).
fn pinger_placed_on_both(before: &ClusterView, after: &ClusterView, owner: &str) -> usize {
    (0..64)
        .find(|index| {
            let target = pinger_target(*index);
            before.owner(&target).map(|m| m.node_id.as_str()) == Some(owner)
                && after.owner(&target).map(|m| m.node_id.as_str()) == Some(owner)
        })
        .expect("a pinger id placed on the survivor in both views")
}

// ---------------------------------------------------------------------------
// benchmark scenarios (same as fabric_memory.rs)
// ---------------------------------------------------------------------------

/// `benchmark ping` across three replicated-backend nodes: every named
/// pinger runs on the node its id hashes to, asks cross the wire to the
/// HRW owner of `pingeeX`, and every reply is `pong`.
#[tokio::test]
async fn ping_named_three_nodes() {
    const LISTENERS: usize = 6;
    const PINGERS: usize = 3;
    const COUNT: u64 = 24;

    let new_factory = || {
        Arc::new(PingFactory {
            listeners: LISTENERS,
        }) as Arc<dyn Factory>
    };
    let fabric = start_trio([new_factory(), new_factory(), new_factory()]).await;

    let stats = Arc::new(PingStats::new());
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..PINGERS {
        let from = named_pinger(index).from;
        let node = host_of(&fabric.nodes, &from).await;
        tasks.spawn(run_pinger(
            node,
            from,
            LISTENERS,
            COUNT,
            Duration::from_secs(5),
            1000 + index as u64,
            Arc::clone(&stats),
        ));
    }
    while let Some(joined) = tasks.join_next().await {
        assert!(joined.is_ok(), "pinger task panicked");
    }

    assert_eq!(stats.failed(), 0, "every cross-node ask answered pong");
    assert_eq!(stats.sent(COUNT), COUNT, "the whole ping budget ran");
    fabric.shutdown().await;
}

/// `benchmark ping --ephemeral`: allocated reply ids are placed on
/// their allocating node by construction; the `pong`s come back routed
/// to that same id under every node's view.
#[tokio::test]
async fn ping_ephemeral_three_nodes() {
    const LISTENERS: usize = 6;
    const PINGERS: usize = 3;
    const COUNT: u64 = 24;

    let new_factory = || {
        Arc::new(PingFactory {
            listeners: LISTENERS,
        }) as Arc<dyn Factory>
    };
    let fabric = start_trio([new_factory(), new_factory(), new_factory()]).await;

    let stats = Arc::new(PingStats::new());
    let mut tasks = tokio::task::JoinSet::new();
    for slot in 0..PINGERS {
        let node = Arc::clone(&fabric.nodes[slot % fabric.nodes.len()]);
        let pinger = ephemeral_pinger(&node).await;
        tasks.spawn(run_pinger(
            node,
            pinger.from,
            LISTENERS,
            COUNT,
            Duration::from_secs(5),
            2000 + slot as u64,
            Arc::clone(&stats),
        ));
    }
    while let Some(joined) = tasks.join_next().await {
        assert!(joined.is_ok(), "pinger task panicked");
    }

    assert_eq!(stats.failed(), 0, "every ephemeral ask answered pong");
    assert_eq!(stats.sent(COUNT), COUNT, "the whole ping budget ran");
    fabric.shutdown().await;
}

/// `benchmark roundrobin`: the token ring runs K tells over N targets,
/// each relay sending as the id it received on; consecutive ids hash to
/// different nodes, so the tells cross node boundaries.
#[tokio::test]
async fn roundrobin_three_nodes() {
    const TARGETS: usize = 3;
    const COUNT: u64 = 12; // four laps of a three-target ring

    let run = Arc::new(RingRun::new(TARGETS, COUNT));
    let factories: [Arc<RingFactory>; 3] =
        std::array::from_fn(|_| Arc::new(RingFactory::new(Arc::clone(&run))));
    let dyn_factories: [Arc<dyn Factory>; 3] =
        std::array::from_fn(|i| Arc::clone(&factories[i]) as Arc<dyn Factory>);
    let fabric = start_trio(dyn_factories).await;
    for (node, factory) in fabric.nodes.iter().zip(&factories) {
        factory.attach(node);
    }

    for index in 0..TARGETS {
        host_of(&fabric.nodes, &roundrobin_target(index)).await;
    }
    let kicker = host_of(&fabric.nodes, &roundrobin_target(0)).await;
    assert!(kick(&kicker, &run).await, "kick acked");
    assert!(
        run.finished(Duration::from_secs(30)).await,
        "ring completed {COUNT} sends over {TARGETS} targets across 3 nodes (sent {}, failed {})",
        run.delivered(),
        run.failed()
    );

    fabric.shutdown().await;
}

/// Placement sanity: named listener/pinger/ring ids all resolve to some
/// member once the gossip cluster has formed.
#[tokio::test]
async fn all_scenario_ids_are_placed() {
    let new_factory = || Arc::new(PingFactory { listeners: 4 }) as Arc<dyn Factory>;
    let fabric = start_trio([new_factory(), new_factory(), new_factory()]).await;

    let probes = [
        ping_target(0),
        ping_target(3),
        pinger_target(0),
        roundrobin_target(2),
    ];
    for probe in &probes {
        host_of(&fabric.nodes, probe).await;
    }

    fabric.shutdown().await;
}

// ---------------------------------------------------------------------------
// churn scenarios
// ---------------------------------------------------------------------------

/// Graceful-departure reroute: shutting `node-3` down announces its
/// leave over the gossip plane; once the survivors' views shrink, a
/// ping listener that lived on it answers from its new HRW owner
/// (activation creates the copy). The store-side lease was tombstoned
/// by `release_all`, so the new owner's grant is not blocked by a live
/// row (§ 21.3).
#[tokio::test]
async fn departed_node_reroutes_after_leave() {
    let new_factory = || Arc::new(PingFactory { listeners: 64 }) as Arc<dyn Factory>;
    let fabric = start_trio([new_factory(), new_factory(), new_factory()]).await;
    let departed = fabric.node(DEPARTED);
    let survivor = fabric.node(SURVIVOR);

    let members = fabric.stores[0].members().await.expect("live members");
    let before = ClusterView::new(members.clone());
    let after = ClusterView::new(
        members
            .into_iter()
            .filter(|m| m.node_id != DEPARTED)
            .collect(),
    );
    let index = ping_moved_between(&before, DEPARTED, &after, SURVIVOR);
    let target = ping_target(index);

    // Pre-departure: node-3 hosts the listener and answers.
    expect_pong(&departed, &target).await;

    // Graceful shutdown: release_all + leave.
    departed.shutdown().await;
    wait_view_len(&survivor, 2, Duration::from_secs(10)).await;

    // Reroute: the same id now hashes to the survivor, which activates
    // its own copy and answers.
    expect_pong(&survivor, &target).await;

    for node in &fabric.nodes {
        if node.identity().node_id() != DEPARTED {
            node.shutdown().await;
        }
    }
}

/// NACK-and-retry (R-MSG-4): with `node-1`'s store reads frozen at the
/// healthy trio and `node-3` departed, an ask for a moved target is
/// placed on `node-3` by the stale view and refused (the fabric port
/// is gone — a connect failure is retryable exactly like
/// `Nack(NotOwner)`); after the thaw lets the poll loop refresh the
/// view, the retry delivers on the new owner. Never Ok-and-lost.
#[tokio::test]
async fn stale_view_refusal_then_retry() {
    let new_factory = || Arc::new(PingFactory { listeners: 64 }) as Arc<dyn Factory>;
    let mut sender_cfg = test_config();
    sender_cfg.send_attempts = 20;
    sender_cfg.view_refresh_backoff = Duration::from_millis(100);
    let fabric = start_trio_with_configs(
        [new_factory(), new_factory(), new_factory()],
        [sender_cfg, test_config(), test_config()],
    )
    .await;
    let departed = fabric.node(DEPARTED);
    let survivor = fabric.node(SURVIVOR);

    let members = fabric.stores[0].members().await.expect("live members");
    let before = ClusterView::new(members.clone());
    let after = ClusterView::new(
        members
            .into_iter()
            .filter(|m| m.node_id != DEPARTED)
            .collect(),
    );
    let index = ping_moved_between(&before, DEPARTED, &after, SURVIVOR);
    let target = ping_target(index);
    let from = pinger_target(pinger_placed_on_both(&before, &after, SURVIVOR));
    expect_pong(&departed, &target).await;

    // Freeze the sender's store reads, then depart node-3 and wait for
    // a survivor to observe the shrink (node-2 polls live reads).
    fabric.stores[0].freeze_views();
    departed.shutdown().await;
    let witness = fabric.node("node-2");
    wait_view_len(&witness, 2, Duration::from_secs(10)).await;
    // The premise: the sender still believes the trio (frozen reads).
    assert_eq!(survivor.view().await.len(), 3, "sender view held stale");

    // Let go ~300 ms into the ask: the first attempts hit node-3's dead
    // port (retryable), the poll loop refreshes after the thaw, and a
    // later attempt delivers on node-1 — reachable only via the retry
    // path.
    fabric.stores[0].thaw_views();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let pong = survivor
        .client()
        .ask_with(&from, target.clone(), PING_BYTES.to_vec())
        .await
        .expect("ask answered after stale-view retry");
    assert_eq!(pong, PONG_BYTES);

    // With the refreshed view placing the moved id here, sending as the
    // id itself works directly again.
    expect_pong(&survivor, &target).await;

    for node in &fabric.nodes {
        if node.identity().node_id() != DEPARTED {
            node.shutdown().await;
        }
    }
}
