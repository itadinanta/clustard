//! Live Redis/Valkey coordination tests (DESIGN § 20): the semantics
//! suite of `tests/memory_store.rs` / `tests/cassandra_store.rs` on the
//! **real server clock** — expiry is the native key TTL, so every lapse
//! is observed by a short wall-clock sleep instead of a paused-clock
//! `advance` (the sub-second `PX` granularity makes this cheap, unlike
//! the second-floor Cassandra twin).
//!
//! Skipped (passing) unless `CLUSTARD_REDIS_TEST=1` is set (see
//! `common::redis` for the env contract; each test owns a fresh db,
//! flushed at connect and teardown).
//!
//! Two assertions **diverge from the SQL twins on purpose** (marked
//! below): a Redis lease key that expires is *physically gone*, so (a)
//! the same incarnation re-acquiring after expiry **bumps** the epoch
//! (the SQL stores keep the expired row and its epoch), and (b) a late
//! `renew` finds nothing to revive. Both keep the lineage monotonic —
//! which is all fencing requires — and match the Cassandra behavior.

#![cfg(feature = "redis")]

mod common;

use std::time::Duration;

use clustard::{LeaseStore, Member, MembershipStore, NodeIdentity, RedisStore, TargetId};
use common::redis;

/// The store-suite block of test dbs (see `common::redis`).
const DB_BASE: u8 = 1;

/// Wall-clock margin past a 200 ms TTL: generous enough to absorb test
/// scheduling jitter, short enough to keep the suite quick.
const EXPIRY_WAIT: Duration = Duration::from_millis(400);

fn tid(id: &str) -> TargetId {
    TargetId::new(id.as_bytes().to_vec())
}

/// Same name, fresh incarnation (a restart of the same StatefulSet slot).
fn restart_of(me: &NodeIdentity) -> NodeIdentity {
    NodeIdentity::with_boot_id(me.node_id(), uuid::Uuid::new_v4(), me.address().to_string())
}

/// `SCAN` returns keys in unspecified order — the suite asserts on the
/// name-sorted set (same view the fabric builds anyway).
async fn sorted_members(store: &RedisStore) -> Vec<Member> {
    let mut members = store.members().await.unwrap();
    members.sort();
    members
}

#[tokio::test]
async fn heartbeat_makes_live_members_and_ttl_removes_them() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let store = redis::connect_store(&server, db, "127.0.0.1:8801").await;

    let a = NodeIdentity::new("node-a");
    let b = NodeIdentity::new("node-b");
    store.heartbeat(&a, Duration::from_secs(30)).await.unwrap();
    store.heartbeat(&b, Duration::from_secs(30)).await.unwrap();
    let members = sorted_members(&store).await;
    assert_eq!(
        members
            .iter()
            .map(|m| m.node_id.as_str())
            .collect::<Vec<_>>(),
        vec!["node-a", "node-b"],
        "live members, ordered by node_id"
    );
    assert_eq!(members[0].address, "127.0.0.1:8801");
    assert_eq!(members[0].boot_id, a.boot_id().to_string());

    // A short-TTL heartbeat lapses on the server's clock without any
    // write: the key itself disappears (native expiry, R-MEM-1).
    let c = NodeIdentity::new("node-c");
    store
        .heartbeat(&c, Duration::from_millis(200))
        .await
        .unwrap();
    assert_eq!(store.members().await.unwrap().len(), 3);
    tokio::time::sleep(EXPIRY_WAIT).await;
    let after = sorted_members(&store).await;
    assert_eq!(after.len(), 2, "expired member dropped from the live set");
    assert!(after.iter().all(|m| m.node_id != "node-c"));

    // Heartbeating again restores liveness.
    store.heartbeat(&c, Duration::from_secs(30)).await.unwrap();
    assert!(
        store
            .members()
            .await
            .unwrap()
            .iter()
            .any(|m| m.node_id == "node-c")
    );

    redis::flush_db(&server, db).await;
}

#[tokio::test]
async fn heartbeat_upsert_replaces_the_incarnation_in_place() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let store = redis::connect_store(&server, db, "127.0.0.1:8802").await;

    let first = NodeIdentity::new("node-a");
    store
        .heartbeat(&first, Duration::from_secs(30))
        .await
        .unwrap();
    // A restart of the same name replaces the boot id in place: one live
    // row, the new incarnation. The address is the handle's own advertise
    // address (it belongs to the process, not the identity), so it stays.
    let second = NodeIdentity::with_boot_id("node-a", uuid::Uuid::new_v4(), "10.0.0.9:9".into());
    store
        .heartbeat(&second, Duration::from_secs(30))
        .await
        .unwrap();
    let members = sorted_members(&store).await;
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].boot_id, second.boot_id().to_string());
    assert_eq!(members[0].address, "127.0.0.1:8802");

    redis::flush_db(&server, db).await;
}

#[tokio::test]
async fn leave_is_guarded_by_the_boot_id() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let store = redis::connect_store(&server, db, "127.0.0.1:8803").await;

    let me = NodeIdentity::new("node-a");
    store.heartbeat(&me, Duration::from_secs(30)).await.unwrap();
    // A stale incarnation (same name, other boot id) must not delete the
    // row its successor is heartbeating.
    store.leave(&restart_of(&me)).await.unwrap();
    assert_eq!(store.members().await.unwrap().len(), 1);
    store.leave(&me).await.unwrap();
    assert!(store.members().await.unwrap().is_empty());

    redis::flush_db(&server, db).await;
}

#[tokio::test]
async fn acquire_cas_holds_epoch_for_self_and_refuses_live_foreigners() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let store = redis::connect_store(&server, db, "127.0.0.1:8804").await;

    let a = NodeIdentity::new("node-a");
    let b = NodeIdentity::new("node-b");
    let target = tid("t1");

    // Fresh acquire: epoch 1. Re-acquiring one's own live lease keeps it.
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(1)
    );
    // A live foreign holder wins nothing.
    assert_eq!(
        store
            .try_acquire(&target, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        None
    );
    // Not even a restart of the *holder's own name* can inherit the lease
    // while it is live: the boot id changed, so the CAS refuses and the
    // new incarnation must wait out the TTL.
    assert_eq!(
        store
            .try_acquire(&target, &restart_of(&a), Duration::from_secs(30))
            .await
            .unwrap(),
        None
    );

    redis::flush_db(&server, db).await;
}

#[tokio::test]
async fn expiry_steal_bumps_the_epoch() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let store = redis::connect_store(&server, db, "127.0.0.1:8805").await;

    let a = NodeIdentity::new("node-a");
    let b = NodeIdentity::new("node-b");
    let target = tid("t1");
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_millis(200))
            .await
            .unwrap(),
        Some(1)
    );
    // The lease lapses server-side (the key vanishes); the first stealer
    // bumps to epoch 2, the same holder's re-acquire then keeps it.
    tokio::time::sleep(EXPIRY_WAIT).await;
    assert_eq!(
        store
            .try_acquire(&target, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_secs(30))
            .await
            .unwrap(),
        None,
        "b holds a live lease"
    );
    assert_eq!(
        store
            .try_acquire(&target, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(2)
    );

    redis::flush_db(&server, db).await;
}

#[tokio::test]
async fn renew_returns_only_still_held_rows() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let store = redis::connect_store(&server, db, "127.0.0.1:8806").await;

    let a = NodeIdentity::new("node-a");
    let b = NodeIdentity::new("node-b");
    let (kept, lost) = (tid("keep"), tid("steal"));
    assert!(
        store
            .try_acquire(&kept, &a, Duration::from_secs(30))
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .try_acquire(&lost, &a, Duration::from_millis(200))
            .await
            .unwrap()
            .is_some()
    );

    // "steal" lapses and node-b takes it over.
    tokio::time::sleep(EXPIRY_WAIT).await;
    assert!(
        store
            .try_acquire(&lost, &b, Duration::from_secs(30))
            .await
            .unwrap()
            .is_some()
    );

    let held = store
        .renew(&a, &[kept.clone(), lost.clone()], Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(held, vec![kept.clone()], "lost row absent ⇒ detected");

    // A renewal under the wrong incarnation matches nothing.
    assert!(
        store
            .renew(
                &restart_of(&a),
                std::slice::from_ref(&kept),
                Duration::from_secs(30)
            )
            .await
            .unwrap()
            .is_empty()
    );
    // Empty batches short-circuit.
    assert!(
        store
            .renew(&a, &[], Duration::from_secs(30))
            .await
            .unwrap()
            .is_empty()
    );

    redis::flush_db(&server, db).await;
}

#[tokio::test]
async fn release_is_owner_guarded_and_keeps_the_epoch_lineage() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let store = redis::connect_store(&server, db, "127.0.0.1:8807").await;

    let a = NodeIdentity::new("node-a");
    let b = NodeIdentity::new("node-b");
    let target = tid("b1");
    assert!(
        store
            .try_acquire(&target, &a, Duration::from_secs(30))
            .await
            .unwrap()
            .is_some()
    );
    // A foreign (or ghost-incarnation) release changes nothing: the lease
    // survives and still refuses b.
    store.release(&target, &b).await.unwrap();
    store.release(&target, &restart_of(&a)).await.unwrap();
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(1)
    );
    // The holder's own release deletes the lease key but never the epoch
    // key (its own durable lineage): re-acquiring bumps the epoch instead
    // of restarting it at 1.
    store.release(&target, &a).await.unwrap();
    assert_eq!(
        store
            .try_acquire(&target, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(2),
        "release deletes the lease; the next grant continues the lineage"
    );

    redis::flush_db(&server, db).await;
}

#[tokio::test]
async fn release_all_clears_only_the_callers_rows() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let store = redis::connect_store(&server, db, "127.0.0.1:8808").await;

    let a = NodeIdentity::new("node-a");
    let b = NodeIdentity::new("node-b");
    let (one, two) = (tid("n1"), tid("n2"));
    assert!(
        store
            .try_acquire(&one, &a, Duration::from_secs(30))
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .try_acquire(&two, &b, Duration::from_secs(30))
            .await
            .unwrap()
            .is_some()
    );

    store.release_all(&a).await.unwrap();
    // a's row gone: stealable at the bumped epoch.
    assert_eq!(
        store
            .try_acquire(&one, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(2)
    );
    // b's untouched row is unaffected (the equality guard skipped it in
    // the sweep).
    assert_eq!(
        store
            .try_acquire(&two, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(1)
    );

    redis::flush_db(&server, db).await;
}

#[tokio::test]
async fn arbitrary_binary_targets_round_trip() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let store = redis::connect_store(&server, db, "127.0.0.1:8809").await;

    let me = NodeIdentity::new("node-a");
    // The opaque-blob generalization: ids are not UTF-8 text — embedded
    // NULs, non-UTF8 bytes and a 256-byte blob all round-trip (lower-hex
    // into the key name), and the renew result keeps the caller's order.
    let targets = [
        TargetId::new(vec![0x01, 0x00, 0xff, 0xfe, b'x', 0x00]),
        TargetId::new(b"domain:partition/leaderboard".to_vec()),
        TargetId::new(vec![0u8; 256]),
    ];
    for target in &targets {
        assert_eq!(
            store
                .try_acquire(target, &me, Duration::from_secs(30))
                .await
                .unwrap(),
            Some(1)
        );
    }
    assert_eq!(
        store
            .renew(&me, &targets, Duration::from_secs(30))
            .await
            .unwrap(),
        targets.to_vec(),
        "the result reproduces the exact byte blobs in caller order"
    );

    redis::flush_db(&server, db).await;
}

// The two cases below are the documented divergences of native key
// expiry from the SQL stores (see the module docs): an expired Redis
// lease is *gone*, so neither "keep the epoch on same-holder re-acquire"
// nor "revive by late renew" is possible — the lineage continues by
// bumping instead, which keeps it monotonic.

#[tokio::test]
async fn expired_lease_reacquired_by_its_incarnation_bumps_the_epoch() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let store = redis::connect_store(&server, db, "127.0.0.1:8811").await;

    let a = NodeIdentity::new("node-a");
    let target = tid("gap");
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_millis(200))
            .await
            .unwrap(),
        Some(1)
    );
    // The lease key vanishes with no stealer. The same incarnation
    // re-acquiring sees an absent lease and bumps (the SQL twins keep the
    // expired row and answer Some(1) here — divergence noted in DESIGN
    // § 20; monotonicity, what fencing needs, holds either way).
    tokio::time::sleep(EXPIRY_WAIT).await;
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(2)
    );

    redis::flush_db(&server, db).await;
}

#[tokio::test]
async fn renew_on_an_expired_lease_finds_nothing_to_revive() {
    let Some(server) = redis::test_server() else {
        return;
    };
    let db = redis::fresh_db(DB_BASE);
    let store = redis::connect_store(&server, db, "127.0.0.1:8812").await;

    let a = NodeIdentity::new("node-a");
    let b = NodeIdentity::new("node-b");
    let target = tid("revive");
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_millis(200))
            .await
            .unwrap(),
        Some(1)
    );
    tokio::time::sleep(EXPIRY_WAIT).await;
    // The lease key expired physically: the holder's late renewal matches
    // nothing (the SQL twins revive the row here — divergence noted in
    // DESIGN § 20).
    assert!(
        store
            .renew(&a, std::slice::from_ref(&target), Duration::from_secs(30))
            .await
            .unwrap()
            .is_empty(),
        "an expired Redis lease is gone, not revived"
    );
    // b can take it, continuing the lineage; a is refused afterwards.
    assert_eq!(
        store
            .try_acquire(&target, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_secs(30))
            .await
            .unwrap(),
        None,
        "b's grant is live and foreign to a"
    );

    redis::flush_db(&server, db).await;
}
