//! `MemoryStore` coordination tests (DESIGN § 5, R-TST-3): the semantics
//! suite ported from `tests/postgres_store.rs`, run on the **paused
//! tokio clock** — `start_paused` + `tokio::time::advance` drive every
//! expiry deterministically (the whole point of the in-process pair:
//! store-side TTL behavior asserted without wall-clock sleeps, and
//! without `CLUSTARD_POSTGRES_TEST`).
//!
//! Parity contract: `MemoryStore` mirrors the `postgres.cluster`
//! statements, so each ported test asserts the same observable behavior
//! as its live-database twin; the two extra cases at the end pin the
//! sub-second semantics the PG suite could not cheaply reach.

#![cfg(feature = "test-util")]

use std::time::Duration;

use clustard::{LeaseStore, Member, MembershipStore, MemoryStore, NodeIdentity, TargetId};

fn tid(id: &str) -> TargetId {
    TargetId::new(id.as_bytes().to_vec())
}

/// Same name, fresh incarnation (a restart of the same StatefulSet slot).
fn restart_of(me: &NodeIdentity) -> NodeIdentity {
    NodeIdentity::with_boot_id(me.node_id(), uuid::Uuid::new_v4(), me.address().to_string())
}

#[tokio::test(start_paused = true)]
async fn heartbeat_makes_live_members_and_ttl_removes_them() {
    let store = MemoryStore::new().with_address("127.0.0.1:8801");

    let a = NodeIdentity::new("node-a");
    let b = NodeIdentity::new("node-b");
    store.heartbeat(&a, Duration::from_secs(30)).await.unwrap();
    store.heartbeat(&b, Duration::from_secs(30)).await.unwrap();
    let members = store.members().await.unwrap();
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

    // A short-TTL heartbeat lapses on the store clock without any write.
    let c = NodeIdentity::new("node-c");
    store
        .heartbeat(&c, Duration::from_millis(200))
        .await
        .unwrap();
    assert_eq!(store.members().await.unwrap().len(), 3);
    tokio::time::advance(Duration::from_millis(201)).await;
    let after: Vec<Member> = store.members().await.unwrap();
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
}

#[tokio::test(start_paused = true)]
async fn heartbeat_upsert_replaces_the_incarnation_in_place() {
    let store = MemoryStore::new().with_address("127.0.0.1:8802");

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
    let members = store.members().await.unwrap();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].boot_id, second.boot_id().to_string());
    assert_eq!(members[0].address, "127.0.0.1:8802");
}

#[tokio::test(start_paused = true)]
async fn leave_is_guarded_by_the_boot_id() {
    let store = MemoryStore::new().with_address("127.0.0.1:8803");

    let me = NodeIdentity::new("node-a");
    store.heartbeat(&me, Duration::from_secs(30)).await.unwrap();
    // A stale incarnation (same name, other boot id) must not delete the
    // row its successor is heartbeating.
    store.leave(&restart_of(&me)).await.unwrap();
    assert_eq!(store.members().await.unwrap().len(), 1);
    store.leave(&me).await.unwrap();
    assert!(store.members().await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn acquire_cas_holds_epoch_for_self_and_refuses_live_foreigners() {
    let store = MemoryStore::new().with_address("127.0.0.1:8804");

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
}

#[tokio::test(start_paused = true)]
async fn expiry_steal_bumps_the_epoch() {
    let store = MemoryStore::new().with_address("127.0.0.1:8805");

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
    // The lease lapses on the store clock; the first stealer bumps to
    // epoch 2, the same holder's re-acquire then keeps it.
    tokio::time::advance(Duration::from_millis(201)).await;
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
}

#[tokio::test(start_paused = true)]
async fn renew_returns_only_still_held_rows() {
    let store = MemoryStore::new().with_address("127.0.0.1:8806");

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
    tokio::time::advance(Duration::from_millis(201)).await;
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
}

#[tokio::test(start_paused = true)]
async fn release_is_owner_guarded_and_keeps_the_epoch_lineage() {
    let store = MemoryStore::new().with_address("127.0.0.1:8807");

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
    // The holder's own release expires-but-keeps the row: re-acquiring
    // bumps the epoch instead of restarting it at 1.
    store.release(&target, &a).await.unwrap();
    assert_eq!(
        store
            .try_acquire(&target, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(2),
        "release expires the row; the next grant continues the lineage"
    );
}

#[tokio::test(start_paused = true)]
async fn release_all_clears_only_the_callers_rows() {
    let store = MemoryStore::new().with_address("127.0.0.1:8808");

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
    // a's row expired: stealable at the bumped epoch.
    assert_eq!(
        store
            .try_acquire(&one, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(2)
    );
    // b's untouched row is unaffected.
    assert_eq!(
        store
            .try_acquire(&two, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(1)
    );
}

#[tokio::test(start_paused = true)]
async fn arbitrary_binary_targets_round_trip() {
    let store = MemoryStore::new().with_address("127.0.0.1:8809");

    let me = NodeIdentity::new("node-a");
    // The opaque-blob generalization: ids are not UTF-8 text — embedded
    // NULs, non-UTF8 bytes and a framing prefix all round-trip, and the
    // renew result keeps the caller's order.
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
}

// The two cases below need sub-second TTL crossings without a stealer —
// the paused clock makes them cheap here, where the live PG twin would
// sleep or race. They pin the acquire/renew asymmetry of the SQL: the
// acquire passes an expired row (epoch kept), renew has no expiry guard.

#[tokio::test(start_paused = true)]
async fn expired_lease_reacquired_by_its_incarnation_keeps_the_epoch() {
    let store = MemoryStore::new().with_address("127.0.0.1:8811");

    let a = NodeIdentity::new("node-a");
    let target = tid("gap");
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_millis(200))
            .await
            .unwrap(),
        Some(1)
    );
    // The lease lapses with no stealer: the same incarnation re-acquires
    // and the epoch continues at 1 — only a boot-id change bumps it.
    tokio::time::advance(Duration::from_millis(201)).await;
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(1),
        "expiry alone does not restart the lineage"
    );
}

#[tokio::test(start_paused = true)]
async fn renew_revives_an_expired_but_unstolen_lease() {
    let store = MemoryStore::new().with_address("127.0.0.1:8812");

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
    tokio::time::advance(Duration::from_millis(201)).await;
    // `lease_renew` has no expiry guard: the holder's late renewal
    // matches its own row and revives it, epoch and all.
    assert_eq!(
        store
            .renew(&a, std::slice::from_ref(&target), Duration::from_secs(30))
            .await
            .unwrap(),
        vec![target.clone()],
        "expired-but-not-stolen rows stay held"
    );
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        store
            .try_acquire(&target, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        None,
        "the revived row is live and foreign to b"
    );
}
