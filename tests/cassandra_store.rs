//! Live-Cassandra coordination-store tests (DESIGN § 16, R-TST-4):
//! heartbeat/membership TTL, boot-guarded leave, the lease acquire LWT
//! (holder pair, epoch bumping, expiry steal), renew with lost-row
//! detection, release / release_all epoch monotonicity, and the blob
//! `target` generalization (arbitrary binary ids round-trip).
//!
//! Skipped (passing) unless `CLUSTARD_CASSANDRA_TEST=1` is set (see
//! `common::cassandra` for the env contract). Each test uses a unique
//! keyspace and drops it at the end. All expiry is store-side, but
//! Cassandra TTLs are whole **seconds** (sub-second values round up),
//! so the short-TTL assertions sleep against the one-second floor.
//! Scan order is unspecified, so live-set assertions compare sorted
//! sets, not server order.

#![cfg(feature = "cassandra")]

use std::time::Duration;

use clustard::{
    CassandraStore, Error, LeaseStore, Member, MembershipStore, NodeIdentity, TargetId,
};

mod common;
use common::cassandra;

/// The store's TTL floor plus slack for the coordinator-side lapse.
const LAPSE: Duration = Duration::from_millis(2_000);

fn tid(id: &str) -> TargetId {
    TargetId::new(id.as_bytes().to_vec())
}

/// Same name, fresh incarnation (a restart of the same StatefulSet slot).
fn restart_of(me: &NodeIdentity) -> NodeIdentity {
    NodeIdentity::with_boot_id(me.node_id(), uuid::Uuid::new_v4(), me.address().to_string())
}

/// Live members sorted by node id (the CQL scan order is unspecified).
async fn sorted_members(store: &CassandraStore) -> Vec<Member> {
    let mut members = store.members().await.unwrap();
    members.sort_by(|a, b| a.node_id.cmp(&b.node_id));
    members
}

#[tokio::test]
async fn connect_creates_keyspace_and_tables_idempotently() {
    let Some(contact) = cassandra::test_contact_point() else {
        return;
    };
    let keyspace = cassandra::fresh_keyspace();
    let store = cassandra::connect_store(&contact, &keyspace, "127.0.0.1:7999").await;
    // A second connect over the same keyspace re-runs the `IF NOT EXISTS`
    // DDL (index included) without error and sees the same (empty) set.
    let again = cassandra::connect_store(&contact, &keyspace, "127.0.0.1:7999").await;
    assert!(store.members().await.unwrap().is_empty());
    assert!(again.members().await.unwrap().is_empty());
    cassandra::drop_keyspace(&contact, &keyspace).await;
}

#[tokio::test]
async fn heartbeat_makes_live_members_and_ttl_removes_them() {
    let Some(contact) = cassandra::test_contact_point() else {
        return;
    };
    let keyspace = cassandra::fresh_keyspace();
    let store = cassandra::connect_store(&contact, &keyspace, "127.0.0.1:8801").await;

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
        vec!["node-a", "node-b"]
    );
    assert_eq!(members[0].address, "127.0.0.1:8801");
    assert_eq!(members[0].boot_id, a.boot_id().to_string());

    // A short-TTL heartbeat lapses store-side without any write (the
    // 900 ms TTL rounds up to Cassandra's one-second floor).
    let c = NodeIdentity::new("node-c");
    store
        .heartbeat(&c, Duration::from_millis(900))
        .await
        .unwrap();
    assert_eq!(store.members().await.unwrap().len(), 3);
    tokio::time::sleep(LAPSE).await;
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

    cassandra::drop_keyspace(&contact, &keyspace).await;
}

#[tokio::test]
async fn heartbeat_upsert_replaces_the_incarnation_in_place() {
    let Some(contact) = cassandra::test_contact_point() else {
        return;
    };
    let keyspace = cassandra::fresh_keyspace();
    let store = cassandra::connect_store(&contact, &keyspace, "127.0.0.1:8802").await;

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
    let members = sorted_members(&store).await;
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].boot_id, second.boot_id().to_string());
    assert_eq!(members[0].address, "127.0.0.1:8802");

    cassandra::drop_keyspace(&contact, &keyspace).await;
}

#[tokio::test]
async fn leave_is_guarded_by_the_boot_id() {
    let Some(contact) = cassandra::test_contact_point() else {
        return;
    };
    let keyspace = cassandra::fresh_keyspace();
    let store = cassandra::connect_store(&contact, &keyspace, "127.0.0.1:8803").await;

    let me = NodeIdentity::new("node-a");
    store.heartbeat(&me, Duration::from_secs(30)).await.unwrap();
    // A stale incarnation (same name, other boot id) must not delete the
    // row its successor is heartbeating.
    store.leave(&restart_of(&me)).await.unwrap();
    assert_eq!(store.members().await.unwrap().len(), 1);
    store.leave(&me).await.unwrap();
    assert!(store.members().await.unwrap().is_empty());

    cassandra::drop_keyspace(&contact, &keyspace).await;
}

#[tokio::test]
async fn acquire_cas_holds_epoch_for_self_and_refuses_live_foreigners() {
    let Some(contact) = cassandra::test_contact_point() else {
        return;
    };
    let keyspace = cassandra::fresh_keyspace();
    let store = cassandra::connect_store(&contact, &keyspace, "127.0.0.1:8804").await;

    let a = NodeIdentity::new("node-a");
    let b = NodeIdentity::new("node-b");
    let target = tid("t1");

    // Fresh acquire: epoch 1 (the durable lineage starts at 1).
    // Re-acquiring one's own live lease keeps it — the self-renewal path.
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
    // while it is live: the holder pair changed, so the LWT refuses and
    // the new incarnation must wait out the TTL.
    assert_eq!(
        store
            .try_acquire(&target, &restart_of(&a), Duration::from_secs(30))
            .await
            .unwrap(),
        None
    );

    cassandra::drop_keyspace(&contact, &keyspace).await;
}

#[tokio::test]
async fn expiry_steal_bumps_the_epoch() {
    let Some(contact) = cassandra::test_contact_point() else {
        return;
    };
    let keyspace = cassandra::fresh_keyspace();
    let store = cassandra::connect_store(&contact, &keyspace, "127.0.0.1:8805").await;

    let a = NodeIdentity::new("node-a");
    let b = NodeIdentity::new("node-b");
    let target = tid("t1");
    assert_eq!(
        store
            .try_acquire(&target, &a, Duration::from_millis(900))
            .await
            .unwrap(),
        Some(1)
    );
    // The lease lapses store-side; the first stealer bumps to epoch 2,
    // the same holder's re-acquire then keeps it.
    tokio::time::sleep(LAPSE).await;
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

    cassandra::drop_keyspace(&contact, &keyspace).await;
}

#[tokio::test]
async fn renew_returns_only_still_held_rows() {
    let Some(contact) = cassandra::test_contact_point() else {
        return;
    };
    let keyspace = cassandra::fresh_keyspace();
    let store = cassandra::connect_store(&contact, &keyspace, "127.0.0.1:8806").await;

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
            .try_acquire(&lost, &a, Duration::from_millis(900))
            .await
            .unwrap()
            .is_some()
    );

    // "steal" lapses and node-b takes it over.
    tokio::time::sleep(LAPSE).await;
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

    cassandra::drop_keyspace(&contact, &keyspace).await;
}

#[tokio::test]
async fn release_is_owner_guarded_and_keeps_the_epoch_lineage() {
    let Some(contact) = cassandra::test_contact_point() else {
        return;
    };
    let keyspace = cassandra::fresh_keyspace();
    let store = cassandra::connect_store(&contact, &keyspace, "127.0.0.1:8807").await;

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
    // The holder's own release deletes the lease row but never the epoch
    // lineage (its own durable table): re-acquiring bumps the epoch
    // instead of restarting it at 1.
    store.release(&target, &a).await.unwrap();
    assert_eq!(
        store
            .try_acquire(&target, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(2),
        "release deletes the row; the next grant continues the lineage"
    );

    cassandra::drop_keyspace(&contact, &keyspace).await;
}

#[tokio::test]
async fn release_all_clears_only_the_callers_rows() {
    let Some(contact) = cassandra::test_contact_point() else {
        return;
    };
    let keyspace = cassandra::fresh_keyspace();
    let store = cassandra::connect_store(&contact, &keyspace, "127.0.0.1:8808").await;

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
    // b's untouched row is unaffected.
    assert_eq!(
        store
            .try_acquire(&two, &b, Duration::from_secs(30))
            .await
            .unwrap(),
        Some(1)
    );

    cassandra::drop_keyspace(&contact, &keyspace).await;
}

#[tokio::test]
async fn arbitrary_binary_targets_round_trip() {
    let Some(contact) = cassandra::test_contact_point() else {
        return;
    };
    let keyspace = cassandra::fresh_keyspace();
    let store = cassandra::connect_store(&contact, &keyspace, "127.0.0.1:8809").await;

    let me = NodeIdentity::new("node-a");
    // The blob generalization: ids are opaque bytes, not UTF-8 text —
    // embedded NULs, non-UTF8 bytes and a framing prefix all round-trip
    // through acquire, the renew guard and the release_all index sweep.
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
        targets.to_vec()
    );
    // The boot-id index finds exactly these blob keys; release_all
    // sweeps them and a fresh acquire continues each lineage at 2.
    store.release_all(&me).await.unwrap();
    for target in &targets {
        assert_eq!(
            store
                .try_acquire(target, &me, Duration::from_secs(30))
                .await
                .unwrap(),
            Some(2)
        );
    }

    cassandra::drop_keyspace(&contact, &keyspace).await;
}

#[tokio::test]
async fn invalid_keyspace_names_fail_before_the_server() {
    let Some(contact) = cassandra::test_contact_point() else {
        return;
    };
    let err = CassandraStore::connect(
        clustard::CassandraConfig {
            contact_points: vec![contact],
            keyspace: "Bad Name".into(),
            prefix: None,
            replication_factor: 1,
        },
        "127.0.0.1:8810",
    )
    .await
    .expect_err("validated client-side");
    assert!(matches!(err, Error::Store(_)), "{err}");
}
