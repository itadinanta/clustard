//! Three-node fabric scenarios on the **live Redis/Valkey backend** over
//! real loopback TCP: the same `benchmark` example behaviors as
//! `fabric_cassandra.rs`, with messages genuinely crossing node
//! boundaries and the lease/heartbeat traffic on the Lua-scripted,
//! natively-expiring keys of DESIGN § 20.
//!
//! Skipped (passing) unless `CLUSTARD_REDIS_TEST=1` is set (see
//! `common::redis` for the env contract). All three nodes share one db
//! (fresh per test, flushed at the start and after the teardown); each
//! node's store carries its own advertise address into the membership
//! row, so peers dial the real bound port. Unlike the store suite, the
//! nodes connect through [`connect_store`] (no flush per connect — the
//! trio forms on one shared db and a later node joining must not wipe
//! the earlier members' rows).

#![cfg(feature = "redis")]

mod common;

use std::{sync::Arc, time::Duration};

use clustard::{ClusterNode, Factory, RedisConfig, RedisStore};
use common::{
    PingFactory, PingStats, RingFactory, RingRun, build_node, ephemeral_pinger, host_of, kick,
    named_pinger, ping_target, pinger_target, redis, reserve_port, roundrobin_target, run_pinger,
    wait_for_cluster,
};

const NODE_NAMES: [&str; 3] = ["node-1", "node-2", "node-3"];

/// Assert messages shared by the two ping scenarios.
const TASK_PANIC: &str = "pinger task panicked";
const BUDGET_DONE: &str = "the whole ping budget ran";

/// The fabric-suite block of test dbs (see `common::redis`).
const DB_BASE: u8 = 17;

/// Connect a node's store handle without touching the db (the trio
/// shares it; [`common::redis::flush_db`] runs once per test up front).
async fn connect_store(server: &str, db: u8, address: &str) -> RedisStore {
    RedisStore::connect_with(
        &RedisConfig {
            url: format!("redis://{server}/{db}"),
        },
        address,
    )
    .await
    .expect("connect")
}

/// Start one node of the trio: a reserved loopback port goes to both the
/// store (stamped into the membership row) and the builder (the TCP peer
/// listener it binds right after), so peers dial the real port.
async fn start_node(
    server: &str,
    db: u8,
    name: &str,
    factory: Arc<dyn Factory>,
) -> Arc<ClusterNode> {
    let port = reserve_port().await;
    let addr = format!("127.0.0.1:{port}");
    let store = Arc::new(connect_store(server, db, &addr).await);
    build_node(store, name, addr, factory).await
}

/// Flush the shared db once, start the trio on it and wait until every
/// view holds all three members. The caller hands `factories` as one Arc
/// per node and keeps whatever handles it needs (the ring attaches
/// per-node clients).
async fn start_trio(
    server: &str,
    db: u8,
    factories: [Arc<dyn Factory>; 3],
) -> Vec<Arc<ClusterNode>> {
    redis::flush_db(server, db).await;
    let mut nodes = Vec::with_capacity(3);
    for (name, factory) in NODE_NAMES.into_iter().zip(factories) {
        nodes.push(start_node(server, db, name, factory).await);
    }
    wait_for_cluster(&nodes, 3, Duration::from_secs(10)).await;
    nodes
}

/// `benchmark ping` across three Redis-backed nodes: every named pinger
/// runs on the node its id hashes to, asks cross the wire to the HRW
/// owner of `pingeeX`, and every reply is `pong` — including replies
/// routed back to the pinger's home node by ordinary placement.
#[tokio::test]
async fn ping_named_three_nodes() {
    const LISTENERS: usize = 6;
    const PINGERS: usize = 3;
    const COUNT: u64 = 24;

    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let new_factory = || {
        Arc::new(PingFactory {
            listeners: LISTENERS,
        }) as Arc<dyn Factory>
    };
    let nodes = start_trio(&server, db, [new_factory(), new_factory(), new_factory()]).await;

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
        assert!(joined.is_ok(), "{TASK_PANIC}");
    }

    assert_eq!(stats.failed(), 0, "every cross-node ask answered pong");
    assert_eq!(stats.sent(COUNT), COUNT, "{BUDGET_DONE}");
    for node in &nodes {
        node.shutdown().await;
    }
    redis::flush_db(&server, db).await;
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

    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let new_factory = || {
        Arc::new(PingFactory {
            listeners: LISTENERS,
        }) as Arc<dyn Factory>
    };
    let nodes = start_trio(&server, db, [new_factory(), new_factory(), new_factory()]).await;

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
        assert!(joined.is_ok(), "{TASK_PANIC}");
    }

    assert_eq!(
        stats.failed(),
        0,
        "every ephemeral cross-node ask answered pong"
    );
    assert_eq!(stats.sent(COUNT), COUNT, "{BUDGET_DONE}");
    for node in &nodes {
        node.shutdown().await;
    }
    redis::flush_db(&server, db).await;
}

/// `benchmark roundrobin` across the trio: the token walks
/// `roundrobin0..2` in HRW-assigned homes, each relay relaying as the id
/// it received on (hosted here by placement), K sends over several laps
/// with no loss — the tells cross node boundaries whenever consecutive
/// ring ids hash apart.
#[tokio::test]
async fn roundrobin_three_nodes() {
    const TARGETS: usize = 3;
    const COUNT: u64 = 12; // four laps of a three-target ring

    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let run = Arc::new(RingRun::new(TARGETS, COUNT));
    let factories: [Arc<RingFactory>; 3] =
        std::array::from_fn(|_| Arc::new(RingFactory::new(Arc::clone(&run))));
    let dyn_factories: [Arc<dyn Factory>; 3] =
        std::array::from_fn(|i| Arc::clone(&factories[i]) as Arc<dyn Factory>);
    let nodes = start_trio(&server, db, dyn_factories).await;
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
    redis::flush_db(&server, db).await;
}

/// Placement sanity: with three live members, named listener/pinger/ring
/// ids of the scenarios all resolve to some member (guards that the
/// views the host_of checks rely on see the same HRW answers everywhere
/// once the cluster has formed).
#[tokio::test]
async fn all_scenario_ids_are_placed() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let new_factory = || Arc::new(PingFactory { listeners: 4 }) as Arc<dyn Factory>;
    let nodes = start_trio(&server, db, [new_factory(), new_factory(), new_factory()]).await;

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
    redis::flush_db(&server, db).await;
}
