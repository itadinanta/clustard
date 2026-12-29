//! Three-node fabric scenarios on the shared in-process
//! [`MemoryStore`] over real loopback TCP — the always-running twin of
//! `tests/fabric_postgres.rs` (which needs a live database): the
//! `benchmark` example's `ping` (named and ephemeral reply ids) and
//! `roundrobin` behaviors as assertions (R-TST-3), **plus the churn
//! cases** — a crashed node's targets reroute after the membership TTL
//! (R-MEM-2/R-PLC-5) and a stale-view ask survives `Nack(NotOwner)` via
//! retry after the view refresh (R-MSG-4).
//!
//! No env gate: one `MemoryStore` table set is the shared store, the
//! nodes are real `ClusterNode`s with real TCP peers. Timing is the real
//! clock (same budgets as the Postgres suite); the churn tests observe
//! store-side expiry and view refreshes rather than racing them, and
//! hold the stale node's view frozen through a `Crashable` store handle
//! so the NACK premise is deterministic.

#![cfg(feature = "test-util")]

mod common;

use std::{
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use clustard::{
    ClusterNode, ClusterView, Config, Epoch, Error, Factory, LeaseStore, Member, MembershipStore,
    MemoryStore, NodeIdentity, Ownership, Result, TargetId,
};
use common::{
    EpochFactory, PING_BYTES, PONG_BYTES, PingFactory, PingStats, RingFactory, RingRun,
    build_node_with_config, ephemeral_pinger, epoch_target, host_of, kick, named_pinger,
    ping_target, pinger_target, reserve_port, roundrobin_target, run_pinger, test_config,
    wait_for_cluster,
};

const NODE_NAMES: [&str; 3] = ["node-1", "node-2", "node-3"];
/// The NACK-side and crash victim: its store handle carries the kill
/// switch (index 2 in `NODE_NAMES`).
const CRASHED: &str = "node-3";
/// The survivor that ends up hosting the moved ids (index 0).
const SURVIVOR: &str = "node-1";

// ---------------------------------------------------------------------------
// Crashable store handle
// ---------------------------------------------------------------------------

/// View-freeze states of a [`Crashable`] handle.
#[derive(Clone, Copy, PartialEq)]
enum Freeze {
    /// Live reads.
    Off,
    /// Every `members()` read answers with the last live snapshot.
    Indef,
    /// Frozen until `d`, then back to live reads.
    Until(tokio::time::Instant),
}

/// A [`MemoryStore`] handle with two failure switches for churn tests,
/// delegating everything else unchanged:
///
/// - [`kill`](Self::kill): heartbeats answer `Ok(())` without writing —
///   the node stops refreshing and its membership row expires on the
///   store clock while the process keeps running. This is the **crash
///   path** (`shutdown()` is the graceful `leave`, which would delete
///   the row immediately and test nothing).
/// - [`freeze_views`](Self::freeze_views): `members()` answers from the
///   last live snapshot, so the owning node's view stays stale while
///   every other node observes the crash — the deterministic premise for
///   the NACK-and-retry test.
#[derive(Clone)]
struct Crashable {
    inner: MemoryStore,
    dead: Arc<AtomicBool>,
    freeze: Arc<StdMutex<Freeze>>,
    last_seen: Arc<StdMutex<Option<Vec<Member>>>>,
}

impl Crashable {
    fn with_address(inner: &MemoryStore, address: &str) -> Self {
        Self {
            inner: inner.with_address(address),
            dead: Arc::new(AtomicBool::new(false)),
            freeze: Arc::new(StdMutex::new(Freeze::Off)),
            last_seen: Arc::new(StdMutex::new(None)),
        }
    }

    /// Stop refreshing: the row expires on the store clock (crash).
    fn kill(&self) {
        self.dead.store(true, Ordering::Relaxed);
    }

    /// Resume refreshing: the same `(name, boot_id)` re-inserts its row.
    fn revive(&self) {
        self.dead.store(false, Ordering::Relaxed);
    }

    /// Freeze this handle's `members()` at the last live snapshot.
    fn freeze_views(&self) {
        *self.freeze.lock().expect("freeze lock") = Freeze::Indef;
    }

    /// Resume live reads at `when` (after the last NACK round the caller
    /// wants to observe).
    fn thaw_views_at(&self, when: tokio::time::Instant) {
        *self.freeze.lock().expect("freeze lock") = Freeze::Until(when);
    }
}

#[async_trait]
impl MembershipStore for Crashable {
    async fn heartbeat(&self, me: &NodeIdentity, ttl: Duration) -> clustard::Result<()> {
        if self.dead.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.inner.heartbeat(me, ttl).await
    }

    async fn members(&self) -> clustard::Result<Vec<Member>> {
        {
            let mut freeze = self.freeze.lock().expect("freeze lock");
            let stale = match *freeze {
                Freeze::Off => false,
                Freeze::Indef => true,
                Freeze::Until(d) => {
                    if tokio::time::Instant::now() < d {
                        true
                    } else {
                        *freeze = Freeze::Off;
                        false
                    }
                }
            };
            if stale {
                return Ok(self
                    .last_seen
                    .lock()
                    .expect("snapshot lock")
                    .clone()
                    .expect("views frozen before any live read"));
            }
        }
        let live = self.inner.members().await?;
        *self.last_seen.lock().expect("snapshot lock") = Some(live.clone());
        Ok(live)
    }

    async fn leave(&self, me: &NodeIdentity) -> clustard::Result<()> {
        self.inner.leave(me).await
    }
}

#[async_trait]
impl LeaseStore for Crashable {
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

/// Three started nodes sharing one `MemoryStore` table set, plus their
/// store handles (the failure switches).
struct Fabric {
    nodes: Vec<Arc<ClusterNode>>,
    stores: Vec<Crashable>,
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

/// Start the trio with the shared `test_config()` on every node and
/// wait until every view holds all three members.
async fn start_trio(factories: [Arc<dyn Factory>; 3]) -> Fabric {
    start_trio_with_configs(factories, [test_config(); 3]).await
}

/// Start the trio with one explicit config per node: a reserved
/// loopback port goes to both the store handle (stamped into the
/// membership row) and the builder (the TCP peer listener bound right
/// after), so peers dial the real port.
async fn start_trio_with_configs(factories: [Arc<dyn Factory>; 3], configs: [Config; 3]) -> Fabric {
    let base = MemoryStore::new();
    let mut stores = Vec::with_capacity(3);
    let mut nodes = Vec::with_capacity(3);
    for ((name, factory), config) in NODE_NAMES.into_iter().zip(factories).zip(configs) {
        let port = reserve_port().await;
        let addr = format!("127.0.0.1:{port}");
        let store = Crashable::with_address(&base, &addr);
        let node =
            build_node_with_config(Arc::new(store.clone()), name, addr, factory, config).await;
        stores.push(store);
        nodes.push(node);
    }
    wait_for_cluster(&nodes, 3, Duration::from_secs(10)).await;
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

/// The pinger index HRW places on `owner` in **both** views: a `from`
/// the sender may use while stale and after the refresh (R-ID-4 refuses
/// a `from` the current view does not host, so the NACK probe cannot
/// send as the moved id itself).
fn pinger_placed_on_both(before: &ClusterView, after: &ClusterView, owner: &str) -> usize {
    (0..64)
        .find(|index| {
            let target = pinger_target(*index);
            before.owner(&target).map(|m| m.node_id.as_str()) == Some(owner)
                && after.owner(&target).map(|m| m.node_id.as_str()) == Some(owner)
        })
        .expect("a pinger id placed on the survivor in both views")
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
/// `view_a` and on `owner_b` under view `view_b` (placement is a pure
/// function of the member set, so the scan is deterministic).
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

// ---------------------------------------------------------------------------
// benchmark scenarios (same as fabric_postgres.rs)
// ---------------------------------------------------------------------------

/// `benchmark ping` across three memory-backed nodes: every named pinger
/// runs on the node its id hashes to, asks cross the wire to the HRW
/// owner of `pingeeX`, and every reply is `pong`.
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

/// `benchmark ping --ephemeral`: allocated reply ids are placed on their
/// allocating node by construction; the `pong`s come back routed to that
/// same id under every node's view.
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
        // Spread the ephemeral pingers one per node.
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
/// member once the cluster has formed.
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
// churn scenarios (the coverage R-TST-3 asked for)
// ---------------------------------------------------------------------------

/// Crash reroute (R-MEM-2, R-PLC-5): killing `node-3`'s heartbeats lets
/// its membership row expire on the store clock; once the survivors'
/// views shrink, a ping listener that lived on the crashed node answers
/// from its new HRW owner, the crashed node's own client refuses to send
/// as the moved id ([`Error::NotHosted`], R-ID-4), and a revived node
/// reclaims its placements. No `leave` is ever written — the graceful
/// path would not be a crash.
#[tokio::test]
async fn crashed_node_reroutes_after_ttl() {
    let new_factory = || Arc::new(PingFactory { listeners: 64 }) as Arc<dyn Factory>;
    let fabric = start_trio([new_factory(), new_factory(), new_factory()]).await;
    let crashed = fabric.node(CRASHED);
    let survivor = fabric.node(SURVIVOR);

    // A pingee that lives on node-3 now and would move to node-1 when
    // node-3 dies (placement is deterministic over the member set).
    let members = fabric.stores[0].members().await.expect("live members");
    let before = ClusterView::new(members.clone());
    let after = ClusterView::new(
        members
            .into_iter()
            .filter(|m| m.node_id != CRASHED)
            .collect(),
    );
    let index = ping_moved_between(&before, CRASHED, &after, SURVIVOR);
    let target = ping_target(index);

    // Pre-crash: node-3 hosts the listener and answers.
    expect_pong(&crashed, &target).await;

    // Crash: heartbeats stop, the row is left to expire (no leave).
    fabric.stores[2].kill();
    // Both the survivor's and the crashed node's own view lose the row
    // once the membership TTL lapses.
    wait_view_len(&survivor, 2, Duration::from_secs(8)).await;
    wait_view_len(&crashed, 2, Duration::from_secs(8)).await;

    // Reroute: the same id now hashes to the survivor, which activates
    // its own copy and answers (at-least-once: the crashed node still
    // holds an orphaned copy — split-view duplicates are the accepted
    // Ownership::View semantics).
    expect_pong(&survivor, &target).await;

    // The crashed node must not send as a target its view no longer
    // places on it (R-ID-4): the client refuses before any network.
    let err = crashed
        .client()
        .ask_with(&target, target.clone(), PING_BYTES.to_vec())
        .await
        .expect_err("the moved id is no longer hosted here");
    assert!(matches!(err, Error::NotHosted), "{err}");

    // Revive: heartbeats resume under the same boot id, the row
    // re-appears, placement returns and the node's original listener
    // answers again.
    fabric.stores[2].revive();
    wait_for_cluster(&fabric.nodes, 3, Duration::from_secs(8)).await;
    expect_pong(&crashed, &target).await;

    fabric.shutdown().await;
}

/// NACK-and-retry (R-MSG-4): with `node-1`'s view frozen at the healthy
/// trio and `node-3` crashed and expired store-side, an ask for a moved
/// target is placed on `node-3` by the stale view, comes back
/// `Nack(NotOwner)` with the believed-owner hint, and the retry after
/// the view refresh delivers it to the new owner — never Ok-and-lost.
///
/// The freeze (a `Crashable` members() seam) removes the poll-phase
/// race: the stale premise holds until the test lets go, and the retry
/// window (`view_refresh_backoff` × `send_attempts`) covers one thawed
/// poll of 200 ms with room.
#[tokio::test]
async fn stale_view_nack_then_retry() {
    let new_factory = || Arc::new(PingFactory { listeners: 64 }) as Arc<dyn Factory>;
    // node-1 (the stale sender): more attempts so the retry budget spans
    // the thaw window; node-3 (the NACK side): fast poll, so its view is
    // refreshed while node-1's is still frozen.
    let mut sender_cfg = test_config();
    sender_cfg.send_attempts = 10;
    sender_cfg.view_refresh_backoff = Duration::from_millis(100);
    let mut nack_side_cfg = test_config();
    nack_side_cfg.poll_interval = Duration::from_millis(100);
    let fabric = start_trio_with_configs(
        [new_factory(), new_factory(), new_factory()],
        [sender_cfg, test_config(), nack_side_cfg],
    )
    .await;
    let crashed = fabric.node(CRASHED);
    let survivor = fabric.node(SURVIVOR);

    let members = fabric.stores[0].members().await.expect("live members");
    let before = ClusterView::new(members.clone());
    let after = ClusterView::new(
        members
            .into_iter()
            .filter(|m| m.node_id != CRASHED)
            .collect(),
    );
    let index = ping_moved_between(&before, CRASHED, &after, SURVIVOR);
    let target = ping_target(index);
    let from = pinger_target(pinger_placed_on_both(&before, &after, SURVIVOR));
    expect_pong(&crashed, &target).await;

    // Freeze the sender's view, then crash node-3 and wait for the row
    // to lapse store-side (observed, not raced).
    fabric.stores[0].freeze_views();
    fabric.stores[2].kill();
    let started = std::time::Instant::now();
    while fabric.stores[1]
        .members()
        .await
        .expect("store members")
        .len()
        > 2
    {
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "the crashed row never expired store-side"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The NACK side has seen its own row expire (poll 100 ms).
    wait_view_len(&crashed, 2, Duration::from_secs(5)).await;
    // The premise: the sender still believes the trio (frozen reads).
    assert_eq!(survivor.view().await.len(), 3, "sender view held stale");

    // Let go ~300 ms into the ask. The ask sends as the stable pinger id
    // (the stale view does not host the moved id, R-ID-4): attempts
    // until the thaw hit node-3's `Nack(NotOwner)` — the only answer
    // node-3 gives for an id its refreshed view places on node-1 — and
    // the first attempt after the thawed poll delivers on node-1. The
    // pong is therefore only reachable through the retry path.
    fabric.stores[0].thaw_views_at(tokio::time::Instant::now() + Duration::from_millis(300));
    let pong = survivor
        .client()
        .ask_with(&from, target.clone(), PING_BYTES.to_vec())
        .await
        .expect("ask answered after Nack(NotOwner) retry");
    assert_eq!(pong, PONG_BYTES);

    // With the refreshed view placing the moved id here, sending as the
    // id itself works directly again.
    expect_pong(&survivor, &target).await;

    fabric.shutdown().await;
}

// ---------------------------------------------------------------------------
// exclusive-lease gate (§ 10) — memory backend
// ---------------------------------------------------------------------------

/// Config for § 10 scenarios: short lease TTL/renew so handoffs and
/// expiry land well inside the test budget.
fn exclusive_config() -> Config {
    Config {
        ownership: Ownership::Exclusive,
        lease_ttl: Duration::from_millis(1_000),
        lease_renew: Duration::from_millis(150),
        ..test_config()
    }
}

/// Partitioned **membership** tables over one shared **lease** table:
/// two nodes that cannot see each other compete for one target — the
/// lease row is the arbiter a partitioned view cannot overrule (§ 10).
struct SplitStore {
    members: MemoryStore,
    leases: Arc<MemoryStore>,
}

impl SplitStore {
    fn new(leases: &Arc<MemoryStore>, address: &str) -> Self {
        Self {
            members: MemoryStore::new().with_address(address),
            leases: Arc::clone(leases),
        }
    }
}

#[async_trait]
impl MembershipStore for SplitStore {
    async fn heartbeat(&self, me: &NodeIdentity, ttl: Duration) -> Result<()> {
        self.members.heartbeat(me, ttl).await
    }

    async fn members(&self) -> Result<Vec<Member>> {
        self.members.members().await
    }

    async fn leave(&self, me: &NodeIdentity) -> Result<()> {
        self.members.leave(me).await
    }
}

#[async_trait]
impl LeaseStore for SplitStore {
    async fn try_acquire(
        &self,
        target: &TargetId,
        me: &NodeIdentity,
        ttl: Duration,
    ) -> Result<Option<Epoch>> {
        self.leases.try_acquire(target, me, ttl).await
    }

    async fn renew(
        &self,
        me: &NodeIdentity,
        targets: &[TargetId],
        ttl: Duration,
    ) -> Result<Vec<TargetId>> {
        self.leases.renew(me, targets, ttl).await
    }

    async fn release(&self, target: &TargetId, me: &NodeIdentity) -> Result<()> {
        self.leases.release(target, me).await
    }

    async fn release_all(&self, me: &NodeIdentity) -> Result<()> {
        self.leases.release_all(me).await
    }
}

/// Split-brain exclusivity (§ 10): membership-partitioned nodes each see
/// only themselves, so both "own" every id — but they share one lease
/// table. The first holder serves at epoch 1; the same id activating on
/// the second node is a terminal `NotAccepted` while the live row
/// stands, and the refusal is per-target. A graceful exit (`release_all`
/// expiring the kept row) hands the survivor the target on the spot at
/// the bumped epoch.
#[tokio::test]
async fn exclusive_lease_refuses_a_second_live_holder() {
    let leases = Arc::new(MemoryStore::new());
    let addr_a = format!("127.0.0.1:{}", reserve_port().await);
    let addr_b = format!("127.0.0.1:{}", reserve_port().await);
    let a = build_node_with_config(
        Arc::new(SplitStore::new(&leases, &addr_a)),
        "split-a",
        addr_a,
        Arc::new(EpochFactory),
        exclusive_config(),
    )
    .await;
    let b = build_node_with_config(
        Arc::new(SplitStore::new(&leases, &addr_b)),
        "split-b",
        addr_b,
        Arc::new(EpochFactory),
        exclusive_config(),
    )
    .await;
    // Each handle sees its own row only: both views are size one.
    wait_for_cluster(&[Arc::clone(&a), Arc::clone(&b)], 1, Duration::from_secs(5)).await;

    let t = epoch_target("solo");
    let answer = a
        .client()
        .ask_anon(t.clone(), Vec::new())
        .await
        .expect("A activates the target at epoch 1");
    assert_eq!(answer.last(), Some(&1));

    // B's own view places the id on B; the shared lease row refuses
    // activation — terminal, non-retryable (§ 12).
    let err = b
        .client()
        .ask_anon(t.clone(), Vec::new())
        .await
        .expect_err("the live foreign holder refuses B");
    assert!(matches!(err, Error::NotAccepted), "{err:?}");

    // The refusal is per-target: B serves other ids normally.
    let other = b
        .client()
        .ask_anon(epoch_target("other"), Vec::new())
        .await
        .expect("B owns the remaining ids");
    assert_eq!(other.last(), Some(&1));

    // A exits gracefully: `release_all` expires the kept row, so B
    // takes over without waiting for the TTL (retry covers the
    // shutdown's own teardown race).
    a.shutdown().await;
    let takeover = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match b.client().ask_anon(t.clone(), Vec::new()).await {
                Ok(answer) if answer.last() == Some(&2) => return answer,
                Ok(_) | Err(Error::NotAccepted) => {}
                Err(err) => panic!("takeover failed: {err}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("B takes the target over after A's release_all");
    assert_eq!(takeover.last(), Some(&2), "the takeover bumps the epoch");

    b.shutdown().await;
}

/// Grow-view move-out (§ 10, § 11 "unload-and-release"): A alone holds
/// ids; B joins the shared table and the HRW subset property places the
/// chosen id on B. A's move-out pass halts the mailbox and **releases
/// the lease without waiting for the TTL**, B takes over at the bumped
/// epoch, and A's client reroutes.
#[tokio::test]
async fn grow_view_move_out_releases_the_lease() {
    let store = MemoryStore::new();
    let addr_a = format!("127.0.0.1:{}", reserve_port().await);
    let addr_b = format!("127.0.0.1:{}", reserve_port().await);

    // Precompute an HRW target the {a, b} view places on B — the names
    // are fixed, so the scores are deterministic across runs.
    let grown = ClusterView::new(vec![
        Member::of(&NodeIdentity::new("node-a"), "127.0.0.1:1"),
        Member::of(&NodeIdentity::new("node-b"), "127.0.0.1:2"),
    ]);
    let t = (0..)
        .map(|i| epoch_target(&format!("move-{i}")))
        .find(|id| grown.owner(id).is_some_and(|m| m.node_id == "node-b"))
        .expect("an HRW target placed on B");

    let a = build_node_with_config(
        Arc::new(store.with_address(&addr_a)),
        "node-a",
        addr_a,
        Arc::new(EpochFactory),
        exclusive_config(),
    )
    .await;
    let answer = a
        .client()
        .ask_anon(t.clone(), Vec::new())
        .await
        .expect("A owns every id while alone");
    assert_eq!(answer.last(), Some(&1));

    // B joins the shared table; both views grow to two.
    let b = build_node_with_config(
        Arc::new(store.with_address(&addr_b)),
        "node-b",
        addr_b,
        Arc::new(EpochFactory),
        exclusive_config(),
    )
    .await;
    wait_for_cluster(&[Arc::clone(&a), Arc::clone(&b)], 2, Duration::from_secs(5)).await;

    // Once A's move-out pass has run, A's ask reroutes to B and answers
    // at epoch 2. While A's poll still holds the stale {a} view the ask
    // answers locally at epoch 1; in the swap-to-release window it may
    // draw a retryable refusal — poll until the takeover.
    let answer = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(answer) = a.client().ask_anon(t.clone(), Vec::new()).await
                && answer.last() == Some(&2)
            {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the moved target answers at epoch 2 after A's release");
    assert_eq!(answer.last(), Some(&2));

    // B is the holder now: a direct ask answers at the same epoch.
    let direct = b
        .client()
        .ask_anon(t.clone(), Vec::new())
        .await
        .expect("B serves the moved target");
    assert_eq!(direct.last(), Some(&2));

    b.shutdown().await;
    a.shutdown().await;
}
