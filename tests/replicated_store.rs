//! Replicated coordination store semantics (DESIGN § 21, R-MEM-7..10,
//! R-SED-1..4, R-LSE-7..8) — the always-running, `MemoryStore`-style
//! suite: one to three in-process `ReplicatedStore`s over real loopback
//! TCP with `tokio::time::pause()`, so the foca timers, the seed-join
//! backoff and the lease TTLs all advance on the deterministic virtual
//! clock (same posture as `tests/memory_store.rs`).
//!
//! Seeds go through the injectable `SeedResolver` seam (§ 21.5): here a
//! gate that hands out the fixed seed address only once the test opens
//! it — the retry-forever-against-a-late-seed posture without any DNS.
//! Fabric and gossip ports are reserved via an ephemeral bind and
//! released (this suite never starts a fabric; the membership rows only
//! need the address value).

#![cfg(feature = "replicated")]

use std::{
    net::{Ipv4Addr, SocketAddr},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use clustard::{
    ClusterView, Error, LeaseStore, MembershipStore, NodeIdentity, ReplicatedConfig,
    ReplicatedStore, SeedResolver, TargetId,
};
use tokio::sync::{Mutex, watch};

const LEASE_TTL: Duration = Duration::from_secs(30);
/// Short enough to expire well inside the (virtual) suspicion window
/// handling of the tests, long enough to survive gossip transit.
const SHORT_TTL: Duration = Duration::from_millis(400);

/// Test timing: everything an order of magnitude faster than the
/// production defaults (validate() still holds: suspicion ≥ 2×interval).
fn fast_cfg() -> ReplicatedConfig {
    ReplicatedConfig {
        seed_backoff: Duration::from_millis(50),
        seed_backoff_max: Duration::from_millis(400),
        swim_interval: Duration::from_millis(100),
        swim_indirect_probes: 0,
        swim_suspicion_timeout: Duration::from_millis(400),
        anti_entropy_interval: Duration::from_millis(200),
        ..ReplicatedConfig::default()
    }
}

/// Resolves each seed string verbatim to its `SocketAddr` — once the
/// gate is open, empty before (the "seed not up yet" posture; the join
/// loop retries with backoff and discovers the peer when it appears).
struct GateResolver {
    open: Arc<Mutex<watch::Receiver<bool>>>,
}

impl SeedResolver for GateResolver {
    fn resolve(
        &self,
        seed: &str,
    ) -> Pin<Box<dyn Future<Output = clustard::Result<Vec<SocketAddr>>> + Send + 'static>> {
        let open = Arc::clone(&self.open);
        let seed = seed.to_owned();
        Box::pin(async move {
            let mut rx = open.lock().await;
            if !*rx.borrow_and_update() && rx.changed().await.is_err() {
                return Ok(Vec::new());
            }
            Ok(vec![seed.parse().map_err(|e| {
                Error::Config(format!("test seed {seed}: {e}"))
            })?])
        })
    }
}

/// (resolver, gate) pair; open the gate with `gate.send(true)`.
fn gated_resolver() -> (Arc<dyn SeedResolver>, watch::Sender<bool>) {
    let (tx, rx) = watch::channel(false);
    (
        Arc::new(GateResolver {
            open: Arc::new(Mutex::new(rx)),
        }),
        tx,
    )
}

/// Always-open resolver for `cfg.seeds` on numeric loopback addresses.
fn open_resolver() -> Arc<dyn SeedResolver> {
    let (resolver, gate) = gated_resolver();
    gate.send(true).expect("open gate");
    resolver
}

/// Resolves every seed name to the **current whole list** behind a
/// lock — the multi-A-record headless-Service model: pods come and go,
/// and each `resolve()` must observe the current answer set.
struct DynamicResolver {
    addrs: Arc<std::sync::Mutex<Vec<SocketAddr>>>,
}

impl DynamicResolver {
    /// (resolver, handle); swap the answer set through the handle.
    fn new() -> (Arc<Self>, Arc<std::sync::Mutex<Vec<SocketAddr>>>) {
        let addrs = Arc::new(std::sync::Mutex::new(Vec::new()));
        (
            Arc::new(Self {
                addrs: Arc::clone(&addrs),
            }),
            addrs,
        )
    }
}

impl SeedResolver for DynamicResolver {
    fn resolve(
        &self,
        _seed: &str,
    ) -> Pin<Box<dyn Future<Output = clustard::Result<Vec<SocketAddr>>> + Send + 'static>> {
        let addrs = Arc::clone(&self.addrs);
        Box::pin(async move { Ok(addrs.lock().expect("test resolver lock").clone()) })
    }
}

/// Ports for addresses this suite **never listens on** (fabric slots,
/// placeholder seeds): a private counter below the kernel ephemeral
/// range, so the reserved-then-dropped `:0` dance can never hand the
/// same port to two parallel tests (the kernel happily reuses a just
/// released port for the next reservation).
fn next_free_port() -> u16 {
    static NEXT: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(21000);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

fn loopback(port: u16) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, port))
}

/// A bound store plus the identity it was bound with (the fabric port
/// is a never-listened counter port — `bind` only requires it to parse
/// and to differ from the gossip address).
struct Node {
    store: Arc<ReplicatedStore>,
    identity: NodeIdentity,
}

fn node_identity(name: &str) -> NodeIdentity {
    NodeIdentity::with_boot_id(
        name,
        uuid::Uuid::now_v7(),
        format!("127.0.0.1:{}", next_free_port()),
    )
}

/// Bind with the always-open gate resolver over `seeds` (address
/// strings), gossip on a kernel-assigned port (`:0`, read back via
/// [`ReplicatedStore::gossip_addr`]).
async fn bind_node(name: &str, cfg: ReplicatedConfig, seeds: Vec<String>) -> Node {
    let identity = node_identity(name);
    let cfg = ReplicatedConfig {
        seeds,
        gossip_addr: loopback(0),
        ..cfg
    };
    let store = ReplicatedStore::bind_with_resolver(&identity, cfg, open_resolver())
        .await
        .expect("bind replicated store");
    Node { store, identity }
}

/// Like [`bind_node`] with an injected resolver (the seed string is
/// whatever the resolver maps; here the whole answer set is shared).
async fn bind_node_with(
    name: &str,
    cfg: ReplicatedConfig,
    seeds: Vec<String>,
    resolver: Arc<dyn SeedResolver>,
) -> Node {
    let identity = node_identity(name);
    let cfg = ReplicatedConfig {
        seeds,
        gossip_addr: loopback(0),
        ..cfg
    };
    let store = ReplicatedStore::bind_with_resolver(&identity, cfg, resolver)
        .await
        .expect("bind replicated store");
    Node { store, identity }
}

async fn names(store: &ReplicatedStore) -> Vec<String> {
    let mut v: Vec<String> = store
        .members()
        .await
        .expect("members")
        .iter()
        .map(|m| m.node_id.to_string())
        .collect();
    v.sort();
    v
}

/// Virtual-time poll until every store's view equals `want` (sorted
/// names); panics with the observed views after the budget.
async fn wait_views(stores: &[&ReplicatedStore], want: &[&str], budget: Duration) {
    let mut last = Vec::new();
    for _ in 0..4_000 {
        last = Vec::new();
        for s in stores {
            last.push(names(s).await);
        }
        if last.iter().all(|v| v.as_slice() == want) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("views never reached {want:?} in {budget:?}, last observed {last:?}");
}

/// Virtual-time poll until `store`'s view drops `gone`.
async fn wait_view_without(store: &ReplicatedStore, gone: &str, budget_ms: u64) {
    for _ in 0..budget_ms {
        let seen = names(store).await;
        if !seen.iter().any(|n| n == gone) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("view never dropped {gone:?} within {budget_ms} virtual ticks");
}

async fn owner_of(store: &ReplicatedStore, target: &TargetId) -> Option<String> {
    let view = ClusterView::new(store.members().await.expect("members"));
    view.owner(target).map(|m| m.node_id.to_string())
}

fn target(name: &str) -> TargetId {
    TargetId::new(name.as_bytes().to_vec())
}

/// Three converged nodes `a` (no seeds), `b` (seeds `a`), `c` (seeds
/// `b` — transitive discovery through `b`'s member feed).
async fn trio() -> (Node, Node, Node) {
    let a = bind_node("a", fast_cfg(), Vec::new()).await;
    let addr_a = a.store.gossip_addr().to_string();
    let b = bind_node("b", fast_cfg(), vec![addr_a]).await;
    let addr_b = b.store.gossip_addr().to_string();
    let c = bind_node("c", fast_cfg(), vec![addr_b]).await;
    wait_views(
        &[&a.store, &b.store, &c.store],
        &["a", "b", "c"],
        Duration::from_secs(30),
    )
    .await;
    (a, b, c)
}

#[tokio::test(start_paused = true)]
async fn single_seedless_store_is_self_only() {
    let a = bind_node("solo", fast_cfg(), Vec::new()).await;
    let rows = a.store.members().await.expect("members");
    assert_eq!(rows.len(), 1, "alone: exactly self");
    assert_eq!(rows[0].node_id, "solo");
    // The row carries the **fabric** address (routing input, § 21.3),
    // not the gossip one.
    assert_eq!(rows[0].address, a.identity.address());
    assert_ne!(rows[0].address, a.store.gossip_addr().to_string());
    assert!(!a.store.is_joined(), "single-node is not a cluster member");
}

#[tokio::test(start_paused = true)]
async fn join_via_seed_converges_all_views() {
    let a = bind_node("a", fast_cfg(), Vec::new()).await;
    let addr_a = a.store.gossip_addr().to_string();
    let b = bind_node("b", fast_cfg(), vec![addr_a]).await;

    wait_views(&[&a.store, &b.store], &["a", "b"], Duration::from_secs(30)).await;
    assert!(b.store.is_joined(), "the joiner is an active member");
    // Both views carry the peer's fabric address (routing works from
    // either side).
    let rows = a.store.members().await.expect("members");
    let row_b = rows.iter().find(|m| m.node_id == "b").expect("b row");
    assert_eq!(row_b.address, b.identity.address());
}

#[tokio::test(start_paused = true)]
async fn join_retries_until_the_seed_comes_up() {
    // The seed address is a never-listened private port: the join loop
    // retries forever (R-SED-2) and converges once the peer binds it.
    let seed_addr = loopback(next_free_port());
    let identity = node_identity("late-comer");
    let (resolver, gate) = gated_resolver();
    let store = ReplicatedStore::bind_with_resolver(
        &identity,
        ReplicatedConfig {
            seeds: vec![seed_addr.to_string()],
            gossip_addr: loopback(0),
            ..fast_cfg()
        },
        resolver,
    )
    .await
    .expect("bind against an unreleased seed port");

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(store.members().await.expect("members").len(), 1);
    assert!(!store.is_joined());

    gate.send(true).expect("open the seed gate");
    // The gate only resolves the address; the peer socket still needs
    // the `a` bind below. Open now, then bind `a` on the seed port.
    let identity_a = NodeIdentity::with_boot_id(
        "a",
        uuid::Uuid::now_v7(),
        format!("127.0.0.1:{}", next_free_port()),
    );
    let store_a = ReplicatedStore::bind_with_resolver(
        &identity_a,
        ReplicatedConfig {
            seeds: Vec::new(),
            gossip_addr: seed_addr,
            ..fast_cfg()
        },
        open_resolver(),
    )
    .await
    .expect("bind a on the seed port");

    wait_views(
        &[&store, &store_a],
        &["a", "late-comer"],
        Duration::from_secs(30),
    )
    .await;
    assert!(store.is_joined());
}

#[tokio::test(start_paused = true)]
async fn self_only_seed_list_binds_single_node() {
    let identity = node_identity("alone");
    let gossip = loopback(next_free_port());
    let store = ReplicatedStore::bind_with_resolver(
        &identity,
        ReplicatedConfig {
            seeds: vec![gossip.to_string()],
            gossip_addr: gossip,
            ..fast_cfg()
        },
        open_resolver(),
    )
    .await
    .expect("self-only seeds must bind (R-SED-4)");
    assert_eq!(store.members().await.expect("members").len(), 1);
    assert!(!store.is_joined());
}

/// One seed **name** resolving to several addresses (the headless
/// Service model, R-SED-1/R-SED-5): every resolved address is an
/// individual seed candidate, so a dead first address must not stop
/// the join against a live later one.
#[tokio::test(start_paused = true)]
async fn multi_address_seed_announces_every_candidate() {
    let a = bind_node("a", fast_cfg(), Vec::new()).await;
    let live = a.store.gossip_addr();
    // Two never-listened addresses ahead of the live one: announcing
    // only the first candidate (or stopping at the first dial failure)
    // would leave `b` outside the cluster forever.
    let dead = vec![loopback(next_free_port()), loopback(next_free_port())];
    let (resolver, answer) = DynamicResolver::new();
    *answer.lock().expect("test resolver lock") =
        dead.into_iter().chain([live]).collect::<Vec<_>>();

    let b = bind_node_with("b", fast_cfg(), vec!["svc:1".into()], resolver).await;
    wait_views(&[&a.store, &b.store], &["a", "b"], Duration::from_secs(30)).await;
    assert!(b.store.is_joined(), "joined through the live candidate");
}

/// The seed name resolving to **self only** (a headless Service whose
/// record set holds nothing else yet) is not a terminal single-node
/// decision: the join loop keeps re-resolving, and when the answer set
/// later gains a peer's address the node joins without a restart.
#[tokio::test(start_paused = true)]
async fn self_only_seed_answer_keeps_polling_and_joins_later() {
    let (resolver, answer) = DynamicResolver::new();
    let b = bind_node_with("b", fast_cfg(), vec!["svc:1".into()], resolver).await;
    // Publish self as the only A record; several backoff rounds pass
    // in "alone" state.
    let b_gossip = b.store.gossip_addr();
    *answer.lock().expect("test resolver lock") = vec![b_gossip];
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(b.store.members().await.expect("members").len(), 1);
    assert!(!b.store.is_joined());

    // The peer appears in the answer set alongside self (the
    // self-filter must not drop the rest of the list).
    let a = bind_node("a", fast_cfg(), Vec::new()).await;
    *answer.lock().expect("test resolver lock") = vec![b_gossip, a.store.gossip_addr()];
    wait_views(&[&a.store, &b.store], &["a", "b"], Duration::from_secs(30)).await;
    assert!(
        b.store.is_joined(),
        "polling after a self-only answer joins later"
    );
}

/// A node whose seed list resolves to self only keeps **serving** the
/// gossip listener: a peer that knows its address can onboard it, and
/// both views converge (the self-only state never closes the door).
#[tokio::test(start_paused = true)]
async fn self_only_seed_node_is_discoverable_by_peers() {
    let (resolver, answer) = DynamicResolver::new();
    let a = bind_node_with("a", fast_cfg(), vec!["svc:1".into()], resolver).await;
    let a_gossip = a.store.gossip_addr();
    *answer.lock().expect("test resolver lock") = vec![a_gossip];
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!a.store.is_joined());

    let b = bind_node("b", fast_cfg(), vec![a_gossip.to_string()]).await;
    wait_views(&[&a.store, &b.store], &["a", "b"], Duration::from_secs(30)).await;
    assert!(
        a.store.is_joined(),
        "the self-only node was onboarded by the peer"
    );
}

#[tokio::test(start_paused = true)]
async fn gossip_addr_may_not_equal_the_fabric_address() {
    let identity = node_identity("clash");
    let bound = ReplicatedStore::bind_with_resolver(
        &identity,
        ReplicatedConfig {
            gossip_addr: identity.address().parse().expect("fabric addr parses"),
            ..fast_cfg()
        },
        open_resolver(),
    )
    .await;
    match bound {
        Ok(_) => panic!("the two planes must not share a port"),
        Err(err) => assert!(matches!(err, Error::Config(_)), "got {err:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn acquire_renew_release_lineage_single_node() {
    let a = bind_node("solo", fast_cfg(), Vec::new()).await;
    let t = target("leaderboard:x");

    let epoch = a
        .store
        .try_acquire(&t, &a.identity, LEASE_TTL)
        .await
        .expect("acquire")
        .expect("the only member owns everything");
    assert_eq!(epoch, 1);

    // Same incarnation, live row: the epoch holds (store CAS posture).
    let again = a
        .store
        .try_acquire(&t, &a.identity, LEASE_TTL)
        .await
        .expect("re-acquire")
        .expect("granted");
    assert_eq!(again, 1);

    // Renew answers exactly the still-held subset, in caller order.
    let held = a
        .store
        .renew(&a.identity, std::slice::from_ref(&t), LEASE_TTL)
        .await
        .expect("renew");
    assert_eq!(held, vec![t.clone()]);

    // Release expires and keeps the row; renew then finds nothing.
    a.store.release(&t, &a.identity).await.expect("release");
    assert!(
        a.store
            .renew(&a.identity, std::slice::from_ref(&t), LEASE_TTL)
            .await
            .expect("renew after release")
            .is_empty()
    );

    // Re-acquire after a release **bumps** the epoch (the tombstone
    // keeps the lineage monotonic, § 21.3).
    let reborn = a
        .store
        .try_acquire(&t, &a.identity, LEASE_TTL)
        .await
        .expect("re-acquire after release")
        .expect("granted");
    assert_eq!(reborn, 2);
}

#[tokio::test(start_paused = true)]
async fn renew_revives_an_expired_but_unstolen_lease() {
    let a = bind_node("solo", fast_cfg(), Vec::new()).await;
    let t = target("leaderboard:revive");
    a.store
        .try_acquire(&t, &a.identity, SHORT_TTL)
        .await
        .expect("acquire")
        .expect("granted");
    tokio::time::sleep(SHORT_TTL + Duration::from_millis(50)).await;
    // No expiry guard on renew (mirrors the store backends): the
    // still-matching incarnation revives at the same epoch.
    let held = a
        .store
        .renew(&a.identity, std::slice::from_ref(&t), LEASE_TTL)
        .await
        .expect("renew");
    assert_eq!(held, vec![t.clone()]);
    let still_ours = a
        .store
        .try_acquire(&t, &a.identity, LEASE_TTL)
        .await
        .expect("re-acquire");
    assert_eq!(still_ours, Some(1), "revival does not bump the epoch");
}

#[tokio::test(start_paused = true)]
async fn placement_gate_refuses_non_owner_grants() {
    let (a, b, c) = trio().await;
    // A target HRW places on `a` or `c` in the shared trio view: `b`
    // must refuse the grant even though its replica is empty for it.
    let mut foreign = None;
    for i in 0..256 {
        let t = target(&format!("gate/{i}"));
        if let Some(owner) = owner_of(&b.store, &t).await
            && owner != "b"
        {
            foreign = Some((t, owner));
            break;
        }
    }
    let (t, owner) = foreign.expect("a target not placed on b");

    let granted = b
        .store
        .try_acquire(&t, &b.identity, LEASE_TTL)
        .await
        .expect("gate check");
    assert!(granted.is_none(), "{owner} owns it; b must not grant");

    // The owner grants it; b still refuses afterwards.
    let (owner_store, owner_identity) = match owner.as_str() {
        "a" => (&a.store, &a.identity),
        "c" => (&c.store, &c.identity),
        other => unreachable!("owner {other}"),
    };
    let epoch = owner_store
        .try_acquire(&t, owner_identity, LEASE_TTL)
        .await
        .expect("owner acquire")
        .expect("owner grant");
    assert!(epoch >= 1);
    assert!(
        b.store
            .try_acquire(&t, &b.identity, LEASE_TTL)
            .await
            .expect("gate check")
            .is_none()
    );
}

#[tokio::test(start_paused = true)]
async fn live_lease_propagates_and_survives_the_owners_exit() {
    let (a, b, c) = trio().await;
    // A target owned by a with a short lease; a's row (live, epoch 1)
    // reaches the peers via the broadcast/digest path. When a's socket
    // dies, SWIM declares it Down; the survivor that owns t then finds
    // a's row expired and grants at a bumped epoch.
    let mut owned = None;
    for i in 0..256 {
        let t = target(&format!("propagate/{i}"));
        if owner_of(&a.store, &t).await.as_deref() == Some("a") {
            owned = Some(t);
            break;
        }
    }
    let t = owned.expect("a target owned by a");
    let epoch_a = a
        .store
        .try_acquire(&t, &a.identity, SHORT_TTL)
        .await
        .expect("a acquires")
        .expect("granted");

    // Let the live row propagate (virtual time is free: several probe
    // cycles), then let it expire everywhere before pulling the plug.
    tokio::time::sleep(Duration::from_secs(2)).await;
    tokio::time::sleep(SHORT_TTL + Duration::from_millis(100)).await;
    drop(a);
    for store in [&b.store, &c.store] {
        wait_view_without(store, "a", 5_000).await;
    }
    let (steal, moved) = if owner_of(&b.store, &t).await.as_deref() == Some("b") {
        (&b, &b.identity)
    } else {
        (&c, &c.identity)
    };
    let epoch = steal
        .store
        .try_acquire(&t, moved, LEASE_TTL)
        .await
        .expect("steal")
        .expect("the new owner grants an expired foreign lease");
    assert!(
        epoch > epoch_a,
        "stealing an expired foreign lease bumps the epoch"
    );
    // The third node refuses the same target (gate, or the converged
    // live foreign row).
    let (other, other_identity) = if std::ptr::eq(steal, &b) {
        (&c, &c.identity)
    } else {
        (&b, &b.identity)
    };
    let mut refused = false;
    for _ in 0..2_000 {
        if other
            .store
            .try_acquire(&t, other_identity, LEASE_TTL)
            .await
            .expect("third acquire")
            .is_none()
        {
            refused = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(refused, "the third node refuses (gate or live foreign row)");
}

#[tokio::test(start_paused = true)]
async fn release_tombstone_reaches_the_peers() {
    let (a, b, c) = trio().await;
    // Pick a target owned by a; acquire long, release; then drop a.
    // The survivors see the tombstone (epoch 1, released), not a live
    // row, so once a is Down the new owner re-grants at epoch 2+ —
    // the release's epoch bump is visible cluster-wide.
    let mut owned = None;
    for i in 0..256 {
        let t = target(&format!("tomb/{i}"));
        if owner_of(&a.store, &t).await.as_deref() == Some("a") {
            owned = Some(t);
            break;
        }
    }
    let t = owned.expect("a target owned by a");
    a.store
        .try_acquire(&t, &a.identity, LEASE_TTL)
        .await
        .expect("acquire")
        .expect("granted");
    a.store.release(&t, &a.identity).await.expect("release");
    // Gossip transit for the tombstone: several probe + anti-entropy
    // cycles of virtual time.
    tokio::time::sleep(Duration::from_secs(2)).await;
    drop(a);
    for store in [&b.store, &c.store] {
        wait_view_without(store, "a", 5_000).await;
    }
    let (store, identity) = if owner_of(&b.store, &t).await.as_deref() == Some("b") {
        (&b.store, &b.identity)
    } else {
        (&c.store, &c.identity)
    };
    let epoch = store
        .try_acquire(&t, identity, LEASE_TTL)
        .await
        .expect("post-mortem acquire")
        .expect("the released lease is grantable");
    assert!(epoch >= 2, "the tombstone keeps the lineage monotonic");
}

/// Epoch lineage across a full cycle **with the gossip swarm running**
/// (the single-node lineage test can't catch merge-induced bumps or
/// resurrections): acquire → release → re-acquire → release must walk
/// 1, 2 exactly, and after the holder leaves a peer must take over at
/// epoch 3 — foca's cached re-transmissions (the old live row, the old
/// tombstone) must never re-bump or resurrect anywhere.
#[tokio::test(start_paused = true)]
async fn lease_lineage_survives_gossip_retransmission() {
    let (a, b, c) = trio().await;
    // Probe for a target HRW places on `a` in the shared trio view.
    let mut lineage = None;
    for i in 0..256 {
        let t = target(&format!("lineage/{i}"));
        if owner_of(&a.store, &t).await.as_deref() == Some("a") {
            lineage = Some(t);
            break;
        }
    }
    let target = lineage.expect("a target placed on a");

    let epoch = a
        .store
        .try_acquire(&target, &a.identity, LEASE_TTL)
        .await
        .expect("acquire")
        .expect("owner acquire");
    assert_eq!(epoch, 1, "fresh grant at epoch 1");
    tokio::time::sleep(Duration::from_millis(300)).await;

    a.store
        .release(&target, &a.identity)
        .await
        .expect("release");
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Re-acquire after own release: the replica's bump rule (a
    // same-epoch grant would lose to its own tombstone) → epoch 2,
    // never higher (stale re-forwards must not double-bump).
    let epoch = a
        .store
        .try_acquire(&target, &a.identity, LEASE_TTL)
        .await
        .expect("re-acquire")
        .expect("granted");
    assert_eq!(epoch, 2, "re-acquire after tombstone bumps to exactly 2");
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Release, let the tombstone circulate, then leave: the new
    // placement owner must pick the lineage up at exactly epoch 3 —
    // proof the peers converged on the tombstoned epoch-2 state (a
    // resurrected live row would refuse the grant, a phantom bump
    // would grant at 4+).
    a.store
        .release(&target, &a.identity)
        .await
        .expect("release");
    tokio::time::sleep(Duration::from_millis(300)).await;
    a.store.leave(&a.identity).await.expect("leave");
    wait_view_without(&b.store, "a", 1_000).await;
    wait_view_without(&c.store, "a", 1_000).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let stolen_b = b
        .store
        .try_acquire(&target, &b.identity, LEASE_TTL)
        .await
        .expect("steal attempt b");
    let stolen_c = c
        .store
        .try_acquire(&target, &c.identity, LEASE_TTL)
        .await
        .expect("steal attempt c");
    let stolen = stolen_b.or(stolen_c).expect("the new owner grants");
    assert_eq!(stolen, 3, "steal continues the lineage at 3");
    assert!(
        stolen_b.is_none() || stolen_c.is_none(),
        "exactly one of b/c may hold it"
    );
}

#[tokio::test(start_paused = true)]
async fn graceful_leave_removes_the_member_everywhere() {
    let (a, b, _c) = trio().await;
    b.store.leave(&b.identity).await.expect("leave");
    wait_view_without(&a.store, "b", 5_000).await;
}

#[tokio::test(start_paused = true)]
async fn release_all_clears_only_the_callers_rows() {
    let (a, _b, _c) = trio().await;
    // Solo-style: a owns whatever it grants in the trio view only when
    // placed here — use allocate-free probes: grant through the gate.
    let mut targets = Vec::new();
    for i in 0..256 {
        let t = target(&format!("mine/{i}"));
        if owner_of(&a.store, &t).await.as_deref() == Some("a") {
            targets.push(t);
            if targets.len() == 2 {
                break;
            }
        }
    }
    assert_eq!(targets.len(), 2, "two targets placed on a");
    for t in &targets {
        a.store
            .try_acquire(t, &a.identity, LEASE_TTL)
            .await
            .expect("acquire")
            .expect("granted");
    }
    let held = a
        .store
        .renew(&a.identity, &targets, LEASE_TTL)
        .await
        .expect("renew");
    assert_eq!(held, targets);
    a.store.release_all(&a.identity).await.expect("release_all");
    assert!(
        a.store
            .renew(&a.identity, &targets, LEASE_TTL)
            .await
            .expect("renew after release_all")
            .is_empty()
    );
}

#[tokio::test(start_paused = true)]
async fn heartbeat_is_a_noop_and_views_ignore_it() {
    let a = bind_node("solo", fast_cfg(), Vec::new()).await;
    // Heartbeats neither add nor remove rows (§ 21.2: membership is
    // SWIM's alone).
    a.store
        .heartbeat(&a.identity, Duration::from_secs(1))
        .await
        .expect("no-op heartbeat");
    assert_eq!(a.store.members().await.expect("members").len(), 1);
    let stranger = node_identity("ghost");
    a.store
        .heartbeat(&stranger, Duration::from_secs(1))
        .await
        .expect("no-op heartbeat for a stranger");
    assert_eq!(a.store.members().await.expect("members").len(), 1);
}
