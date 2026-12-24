//! Single-node fabric scenarios on the **in-memory stub store** with the
//! in-process loopback carrier: the `benchmark` example's `ping` (named
//! and ephemeral reply ids) and `roundrobin` behaviors as assertions —
//! every ask returns `pong`, the token ring completes K sends across
//! multiple laps, nothing is lost.
//!
//! The stub view holds exactly self, so every placement (listeners,
//! pinger ids, ring targets) is local: this is the R-SNG-1 path where
//! HRW over one member always answers self.

mod common;

use std::{sync::Arc, time::Duration};

use clustard::{ClusterNode, Factory, LeaseStore, MembershipStore, NodeIdentity, StubStore};
use common::{
    PingFactory, PingStats, RingFactory, RingRun, TARGET_PREFIX, ephemeral_pinger, kick,
    named_pinger, run_pinger,
};

/// One single-node cluster over the stub store + loopback carrier.
/// `factory` is wired per scenario; ring callers keep their concrete
/// `Arc<RingFactory>` to `attach` the node's client after start.
async fn start_solo(factory: Arc<dyn Factory>) -> Arc<ClusterNode> {
    let store = Arc::new(StubStore::new("loopback"));
    let membership: Arc<dyn MembershipStore> = store.clone();
    let leases: Arc<dyn LeaseStore> = store;
    ClusterNode::builder()
        .identity(NodeIdentity::new("solo"))
        .advertise_addr("loopback")
        .stores(membership, leases)
        .factory(factory)
        .loopback_transport()
        .config(common::test_config())
        .start()
        .await
        .expect("solo node starts")
}

/// `benchmark ping` on one node with named pinger ids: asks from placed
/// `pingerX` ids reach their HRW listener and every reply is `pong`
/// (the reply destination is routed by ordinary placement).
#[tokio::test]
async fn ping_named_single_node() {
    const LISTENERS: usize = 3;
    const PINGERS: usize = 2;
    const COUNT: u64 = 12;

    let node = start_solo(Arc::new(PingFactory {
        listeners: LISTENERS,
    }))
    .await;

    let stats = Arc::new(PingStats::new());
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..PINGERS {
        tasks.spawn(run_pinger(
            Arc::clone(&node),
            named_pinger(index).from,
            LISTENERS,
            COUNT,
            Duration::from_secs(3),
            1000 + index as u64,
            Arc::clone(&stats),
        ));
    }
    while let Some(joined) = tasks.join_next().await {
        assert!(joined.is_ok(), "pinger task panicked");
    }

    assert_eq!(stats.failed(), 0, "every ask answered pong");
    assert_eq!(stats.sent(COUNT), COUNT, "the whole ping budget ran");
    node.shutdown().await;
}

/// `benchmark ping --ephemeral` on one node: per-pinger allocated reply
/// ids (RAII handles, guaranteed placed on this node) receive their
/// `pong`s routed back through placement like any other target.
#[tokio::test]
async fn ping_ephemeral_single_node() {
    const LISTENERS: usize = 3;
    const PINGERS: usize = 2;
    const COUNT: u64 = 12;

    let node = start_solo(Arc::new(PingFactory {
        listeners: LISTENERS,
    }))
    .await;

    let stats = Arc::new(PingStats::new());
    let mut tasks = tokio::task::JoinSet::new();
    for slot in 0..PINGERS {
        let pinger = ephemeral_pinger(&node).await;
        tasks.spawn(run_pinger(
            Arc::clone(&node),
            pinger.from,
            LISTENERS,
            COUNT,
            Duration::from_secs(3),
            2000 + slot as u64,
            Arc::clone(&stats),
        ));
    }
    while let Some(joined) = tasks.join_next().await {
        assert!(joined.is_ok(), "pinger task panicked");
    }

    assert_eq!(stats.failed(), 0, "every ephemeral ask answered pong");
    assert_eq!(stats.sent(COUNT), COUNT, "the whole ping budget ran");
    node.shutdown().await;
}

/// `benchmark roundrobin` on one node: the token wraps the ring several
/// laps and stops exactly after K sends; the relay that holds the last
/// send declares completion instead of relaying.
#[tokio::test]
async fn roundrobin_single_node() {
    const TARGETS: usize = 3;
    const COUNT: u64 = 12; // four laps of a three-target ring

    let run = Arc::new(RingRun::new(TARGETS, COUNT));
    let factory = Arc::new(RingFactory::new(Arc::clone(&run)));
    let node = start_solo(Arc::clone(&factory) as Arc<dyn Factory>).await;
    // Relays activated by this factory send over this node's client.
    factory.attach(&node);

    assert!(kick(&node, &run).await, "kick acked");
    assert!(
        run.finished(Duration::from_secs(20)).await,
        "ring completed {COUNT} sends over {TARGETS} targets (sent {}, failed {})",
        run.delivered(),
        run.failed()
    );
    node.shutdown().await;
}

/// Sanity on the ring ids: the factory prefix stays what the example
/// uses (guards against the shared consts drifting apart from
/// `{TARGET_PREFIX}`).
#[test]
fn ring_prefix_matches_the_example_shape() {
    assert_eq!(TARGET_PREFIX, "roundrobin");
}
