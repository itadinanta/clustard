//! Three-node fabric scenarios on the **live Postgres backend** over
//! real loopback TCP: the `benchmark` example's `ping` (named and
//! ephemeral reply ids) and `roundrobin` behaviors as assertions, with
//! messages genuinely crossing node boundaries — HRW placement spreads
//! listeners, pinger ids and ring targets over the three nodes and the
//! reply routing follows ordinary placement (DESIGN § 3.1).
//!
//! Skipped (passing) unless `CLUSTARD_POSTGRES_TEST=1` is set (see
//! `common::pg` for the env contract). All three nodes share one schema
//! (fresh per test, dropped at the end); each node's store carries its
//! own advertise address into the membership row, so peers dial the
//! real bound port.

#![cfg(feature = "postgres")]

mod common;

use std::{sync::Arc, time::Duration};

use clustard::{ClusterNode, Factory, LeaseStore, MembershipStore, NodeIdentity, TargetId};
use common::{
    PingFactory, PingStats, RingFactory, RingRun, ephemeral_pinger, kick, named_pinger, pg,
    ping_target, pinger_target, roundrobin_target, run_pinger, wait_for_cluster,
};

const NODE_NAMES: [&str; 3] = ["node-1", "node-2", "node-3"];

/// Start one node of the trio: a reserved loopback port goes to both the
/// store (stamped into the membership row) and the builder (the TCP
/// peer listener it binds right after), so peers dial the real port.
/// Sequential connects — the shared-schema DDL must not race.
async fn start_node(
    dsn: &str,
    schema: &str,
    name: &str,
    factory: Arc<dyn Factory>,
) -> Arc<ClusterNode> {
    let port = pg::reserve_port().await;
    let addr = format!("127.0.0.1:{port}");
    let store = Arc::new(pg::connect_store(dsn, schema, &addr).await);
    let membership: Arc<dyn MembershipStore> = store.clone();
    let leases: Arc<dyn LeaseStore> = store;
    ClusterNode::builder()
        .identity(NodeIdentity::new(name))
        .advertise_addr(addr)
        .stores(membership, leases)
        .factory(factory)
        .config(common::test_config())
        .start()
        .await
        .expect("node start")
}

/// Start the trio on a fresh schema and wait until every view holds all
/// three members. The caller hands `factories` as one Arc per node and
/// keeps whatever handles it needs (the ring attaches per-node clients).
async fn start_trio(
    dsn: &str,
    schema: &str,
    factories: [Arc<dyn Factory>; 3],
) -> Vec<Arc<ClusterNode>> {
    let mut nodes = Vec::with_capacity(3);
    for (name, factory) in NODE_NAMES.into_iter().zip(factories) {
        nodes.push(start_node(dsn, schema, name, factory).await);
    }
    wait_for_cluster(&nodes, 3, Duration::from_secs(10)).await;
    nodes
}

/// The node whose current view hosts `target` — a node may only send as
/// a `from` its view places on it (R-ID-4), so pingers and the kick run
/// here, not arbitrarily.
async fn host_of(nodes: &[Arc<ClusterNode>], target: &TargetId) -> Arc<ClusterNode> {
    for node in nodes {
        let view = node.view().await;
        if let Some(owner) = view.owner(target)
            && owner.node_id == node.identity().node_id()
        {
            return Arc::clone(node);
        }
    }
    panic!(
        "no node of {:?} places {target:?} on itself",
        nodes
            .iter()
            .map(|n| n.identity().node_id())
            .collect::<Vec<_>>()
    );
}

/// `benchmark ping` across three Postgres-backed nodes: every named
/// pinger runs on the node its id hashes to, asks cross the wire to the
/// HRW owner of `pingX`, and every reply is `pong` — including replies
/// routed back to the pinger's home node by ordinary placement.
#[tokio::test]
async fn ping_named_three_nodes() {
    const LISTENERS: usize = 6;
    const PINGERS: usize = 3;
    const COUNT: u64 = 24;

    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let new_factory = || {
        Arc::new(PingFactory {
            listeners: LISTENERS,
        }) as Arc<dyn Factory>
    };
    let nodes = start_trio(&dsn, &schema, [new_factory(), new_factory(), new_factory()]).await;

    let stats = Arc::new(PingStats::new());
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..PINGERS {
        let from = named_pinger(index).from;
        let node = host_of(&nodes, &from).await;
        tasks.spawn(run_pinger(
            node,
            from,
            LISTENERS,
            COUNT,
            Duration::from_secs(5),
            3000 + index as u64,
            Arc::clone(&stats),
        ));
    }
    while let Some(joined) = tasks.join_next().await {
        assert!(joined.is_ok(), "pinger task panicked");
    }

    assert_eq!(stats.failed(), 0, "every cross-node ask answered pong");
    assert_eq!(stats.sent(COUNT), COUNT, "the whole ping budget ran");
    for node in &nodes {
        node.shutdown().await;
    }
    pg::drop_schema(&dsn, &schema).await;
}

/// `benchmark ping --ephemeral` across the trio: allocated reply ids are
/// placed on their allocating node by construction; the pinger runs
/// there and the `pong`s come back routed to that same id under every
/// node's view (the HRW subset property, § 3.1).
#[tokio::test]
async fn ping_ephemeral_three_nodes() {
    const LISTENERS: usize = 6;
    const PINGERS: usize = 3;
    const COUNT: u64 = 24;

    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let new_factory = || {
        Arc::new(PingFactory {
            listeners: LISTENERS,
        }) as Arc<dyn Factory>
    };
    let nodes = start_trio(&dsn, &schema, [new_factory(), new_factory(), new_factory()]).await;

    let stats = Arc::new(PingStats::new());
    let mut tasks = tokio::task::JoinSet::new();
    for slot in 0..PINGERS {
        // Spread the ephemeral pingers one per node.
        let node = Arc::clone(&nodes[slot % nodes.len()]);
        let pinger = ephemeral_pinger(&node).await;
        tasks.spawn(run_pinger(
            node,
            pinger.from,
            LISTENERS,
            COUNT,
            Duration::from_secs(5),
            4000 + slot as u64,
            Arc::clone(&stats),
        ));
    }
    while let Some(joined) = tasks.join_next().await {
        assert!(joined.is_ok(), "pinger task panicked");
    }

    assert_eq!(
        stats.failed(),
        0,
        "every ephemeral cross-node ask answered pong"
    );
    assert_eq!(stats.sent(COUNT), COUNT, "the whole ping budget ran");
    for node in &nodes {
        node.shutdown().await;
    }
    pg::drop_schema(&dsn, &schema).await;
}

/// `benchmark roundrobin` across the trio: the token walks
/// `roundrobin0..2` in HRW-assigned homes, each relay relaying as the
/// id it received on (hosted here by placement), K sends over several
/// laps with no loss — the tells cross node boundaries whenever
/// consecutive ring ids hash apart.
#[tokio::test]
async fn roundrobin_three_nodes() {
    const TARGETS: usize = 3;
    const COUNT: u64 = 12; // four laps of a three-target ring

    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let run = Arc::new(RingRun::new(TARGETS, COUNT));
    let factories: [Arc<RingFactory>; 3] =
        std::array::from_fn(|_| Arc::new(RingFactory::new(Arc::clone(&run))));
    let dyn_factories: [Arc<dyn Factory>; 3] =
        std::array::from_fn(|i| Arc::clone(&factories[i]) as Arc<dyn Factory>);
    let nodes = start_trio(&dsn, &schema, dyn_factories).await;
    for (node, factory) in nodes.iter().zip(&factories) {
        factory.attach(node);
    }

    // Every ring target must be placed (views are complete), and the
    // kick must run on roundrobin0's host.
    for index in 0..TARGETS {
        host_of(&nodes, &roundrobin_target(index)).await;
    }
    let kicker = host_of(&nodes, &roundrobin_target(0)).await;
    assert!(kick(&kicker, &run).await, "kick acked");
    assert!(
        run.finished(Duration::from_secs(30)).await,
        "ring completed {COUNT} sends over {TARGETS} targets across 3 nodes (sent {}, failed {})",
        run.delivered(),
        run.failed()
    );

    for node in &nodes {
        node.shutdown().await;
    }
    pg::drop_schema(&dsn, &schema).await;
}

/// Placement sanity: with three live members, named listener/pinger/ring
/// ids of the scenarios all resolve to some member (guards that the
/// views the host_of checks rely on see the same HRW answers everywhere
/// once the cluster has formed).
#[tokio::test]
async fn all_scenario_ids_are_placed() {
    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let new_factory = || Arc::new(PingFactory { listeners: 4 }) as Arc<dyn Factory>;
    let nodes = start_trio(&dsn, &schema, [new_factory(), new_factory(), new_factory()]).await;

    let probes = [
        ping_target(0),
        ping_target(3),
        pinger_target(0),
        roundrobin_target(2),
    ];
    for probe in &probes {
        host_of(&nodes, probe).await;
    }

    for node in &nodes {
        node.shutdown().await;
    }
    pg::drop_schema(&dsn, &schema).await;
}
