//! Live-PostgreSQL coordination-store tests (DESIGN § 14, R-TST-4):
//! heartbeat/membership TTL, boot-guarded leave, the lease acquire CAS
//! (holder pair, epoch bumping, expiry steal), batched renew with
//! lost-row detection, release / release_all epoch monotonicity, and the
//! bytea `target` generalization (arbitrary binary ids round-trip).
//!
//! Skipped (passing) unless `CLUSTARD_POSTGRES_TEST=1` is set (see
//! `common::pg` for the env contract). Each test uses a unique schema
//! and drops it at the end. All expiry is store-side, so TTL assertions
//! sleep against the wall clock with short TTLs.

#![cfg(feature = "postgres")]

use std::time::Duration;

use clustard::{
    ClusterSchema, Error, LeaseStore, Member, MembershipStore, NodeIdentity, PostgresStore,
    TargetId,
};

mod common;
use common::pg;

fn tid(id: &str) -> TargetId {
    TargetId::new(id.as_bytes().to_vec())
}

/// Same name, fresh incarnation (a restart of the same StatefulSet slot).
fn restart_of(me: &NodeIdentity) -> NodeIdentity {
    NodeIdentity::with_boot_id(me.node_id(), uuid::Uuid::new_v4(), me.address().to_string())
}

#[tokio::test]
async fn connect_creates_schema_and_tables_idempotently() {
    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let store = pg::connect_store(&dsn, &schema, "127.0.0.1:7999").await;
    // A second connect over the same schema re-runs the `IF NOT EXISTS`
    // DDL without error and sees the same (empty) live set.
    let again = pg::connect_store(&dsn, &schema, "127.0.0.1:7999").await;
    assert!(store.members().await.unwrap().is_empty());
    assert!(again.members().await.unwrap().is_empty());
    pg::drop_schema(&dsn, &schema).await;
}

#[tokio::test]
async fn heartbeat_makes_live_members_and_ttl_removes_them() {
    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let store = pg::connect_store(&dsn, &schema, "127.0.0.1:8801").await;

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

    // A short-TTL heartbeat lapses store-side without any write.
    let c = NodeIdentity::new("node-c");
    store
        .heartbeat(&c, Duration::from_millis(200))
        .await
        .unwrap();
    assert_eq!(store.members().await.unwrap().len(), 3);
    tokio::time::sleep(Duration::from_millis(400)).await;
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

    pg::drop_schema(&dsn, &schema).await;
}

#[tokio::test]
async fn heartbeat_upsert_replaces_the_incarnation_in_place() {
    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let store = pg::connect_store(&dsn, &schema, "127.0.0.1:8802").await;

    let first = NodeIdentity::new("node-a");
    store
        .heartbeat(&first, Duration::from_secs(30))
        .await
        .unwrap();
    // A restart of the same name replaces the boot id in place: one live
    // row, the new incarnation. The address is the store's own advertise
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

    pg::drop_schema(&dsn, &schema).await;
}

#[tokio::test]
async fn leave_is_guarded_by_the_boot_id() {
    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let store = pg::connect_store(&dsn, &schema, "127.0.0.1:8803").await;

    let me = NodeIdentity::new("node-a");
    store.heartbeat(&me, Duration::from_secs(30)).await.unwrap();
    // A stale incarnation (same name, other boot id) must not delete the
    // row its successor is heartbeating.
    store.leave(&restart_of(&me)).await.unwrap();
    assert_eq!(store.members().await.unwrap().len(), 1);
    store.leave(&me).await.unwrap();
    assert!(store.members().await.unwrap().is_empty());

    pg::drop_schema(&dsn, &schema).await;
}

#[tokio::test]
async fn acquire_cas_holds_epoch_for_self_and_refuses_live_foreigners() {
    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let store = pg::connect_store(&dsn, &schema, "127.0.0.1:8804").await;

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
    // A live foreign holder wins nothing (0 rows).
    assert_eq!(
        store
            .try_acquire(&target, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        None
    );
    // Not even a restart of the *holder's own name* can inherit the lease
    // while it is live: the holder pair changed, so the CAS refuses and
    // the new incarnation must wait out the TTL.
    assert_eq!(
        store
            .try_acquire(&target, &restart_of(&a), Duration::from_secs(30))
            .await
            .unwrap(),
        None
    );

    pg::drop_schema(&dsn, &schema).await;
}

#[tokio::test]
async fn expiry_steal_bumps_the_epoch() {
    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let store = pg::connect_store(&dsn, &schema, "127.0.0.1:8805").await;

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
    // The lease lapses store-side; the first stealer bumps to epoch 2,
    // the same holder's re-acquire then keeps it.
    tokio::time::sleep(Duration::from_millis(400)).await;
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

    pg::drop_schema(&dsn, &schema).await;
}

#[tokio::test]
async fn renew_returns_only_still_held_rows() {
    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let store = pg::connect_store(&dsn, &schema, "127.0.0.1:8806").await;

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
    tokio::time::sleep(Duration::from_millis(400)).await;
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

    pg::drop_schema(&dsn, &schema).await;
}

#[tokio::test]
async fn release_is_owner_guarded_and_keeps_the_epoch_lineage() {
    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let store = pg::connect_store(&dsn, &schema, "127.0.0.1:8807").await;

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

    pg::drop_schema(&dsn, &schema).await;
}

#[tokio::test]
async fn release_all_clears_only_the_callers_rows() {
    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let store = pg::connect_store(&dsn, &schema, "127.0.0.1:8808").await;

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

    pg::drop_schema(&dsn, &schema).await;
}

#[tokio::test]
async fn arbitrary_binary_targets_round_trip() {
    let Some(dsn) = pg::test_dsn() else { return };
    let schema = pg::fresh_schema();
    let store = pg::connect_store(&dsn, &schema, "127.0.0.1:8809").await;

    let me = NodeIdentity::new("node-a");
    // The bytea generalization: ids are opaque blobs, not UTF-8 text —
    // embedded NULs, non-UTF8 bytes and a framing prefix all round-trip.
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
        "the RETURNING set reproduces the exact byte blobs"
    );

    pg::drop_schema(&dsn, &schema).await;
}

#[tokio::test]
async fn invalid_schema_names_fail_before_the_server() {
    let Some(dsn) = pg::test_dsn() else { return };
    let err = PostgresStore::connect(
        &dsn,
        ClusterSchema {
            schema: "Bad Name".into(),
            prefix: None,
        },
        "127.0.0.1:8810",
    )
    .await
    .expect_err("validated client-side");
    assert!(matches!(err, Error::Store(_)), "{err}");
}
