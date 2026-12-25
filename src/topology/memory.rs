//! [`MemoryStore`]: the shared in-process store pair for **multi-node
//! tests only** (DESIGN § 5, feature `test-util`): a `Clone`able handle
//! to one `Arc`-behind-Mutex pair of tables (membership + leases)
//! implementing the same CAS/expiry/epoch semantics as the production
//! stores, so the integration suite runs ≥ 3 real nodes with real
//! loopback TCP and no external store (R-TST-3).
//!
//! Semantics mirror the Postgres backend statement-for-statement
//! (`query/queries.toml`, `postgres.cluster`): unconditional incarnation
//! takeover on `heartbeat`, boot-guarded `leave`, the single-statement
//! lease CAS (absent → epoch 1; the acquire `WHERE` blocks only a live
//! foreign incarnation; the epoch bumps on a **boot-id** change and a
//! re-acquire after plain expiry keeps it), batched renew **without an
//! expiry guard** (an expired-but-not-stolen row revives), and release
//! that expires but keeps the row so the epoch lineage stays monotonic.
//! `tests/memory_store.rs` and the live `tests/postgres_store.rs` hold
//! the same behavioral contract.
//!
//! Expiry math runs on the **tokio clock** ([`tokio::time::Instant`]):
//! under `#[tokio::test(start_paused = true)]` +
//! [`tokio::time::advance`](tokio::time::advance) TTL behavior is
//! deterministic — which is precisely why this store exists and the
//! wall clock never enters the protocol.
//!
//! One handle serves one node: `heartbeat(me, ttl)` carries no address,
//! so per-node handles differ only in their advertised address —
//! [`with_address`](MemoryStore::with_address) clones the handle over
//! the same shared table set (the analogue of one `address` per
//! [`PostgresStore`](crate::PostgresStore) constructor).

use std::{
    collections::HashSet,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};

use async_trait::async_trait;
use tokio::time::Instant;

use crate::{
    core::{NodeIdentity, Result, TargetId},
    mapping::{Epoch, LeaseStore},
    topology::{Member, MembershipStore},
};

/// Membership + lease tables with store-side expiry. Time is the tokio
/// clock so expiry can be driven deterministically in tests.
#[derive(Default)]
struct Tables {
    /// `node_id` → (row, expires-at).
    members: Vec<(Member, Instant)>,
    /// `target` → (holder node, holder boot, epoch, expires-at).
    leases: Vec<(TargetId, String, String, Epoch, Instant)>,
}

/// Shared in-process [`MembershipStore`] + [`LeaseStore`] pair for
/// multi-node tests (DESIGN § 5, feature `test-util`).
///
/// Every [`Clone`] of a handle shares one table set (one simulated
/// database); each handle advertises one address — build per-node
/// handles with [`with_address`](Self::with_address).
#[derive(Clone)]
pub struct MemoryStore {
    tables: Arc<StdMutex<Tables>>,
    /// This handle's peer-reachable address, carried in every
    /// membership row it writes (same role as the backend constructors'
    /// `address` parameter).
    address: String,
}

impl MemoryStore {
    /// A fresh, empty cluster state advertising the empty address — see
    /// [`with_address`](Self::with_address) for per-node handles.
    pub fn new() -> Self {
        Self::default()
    }

    /// Another handle on the **same** cluster state, advertising
    /// `address` (`host:port`) on its heartbeats.
    pub fn with_address(&self, address: impl Into<String>) -> Self {
        Self {
            tables: Arc::clone(&self.tables),
            address: address.into(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Tables> {
        self.tables.lock().expect("memory store lock")
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self {
            tables: Arc::new(StdMutex::new(Tables::default())),
            address: String::new(),
        }
    }
}

#[async_trait]
impl MembershipStore for MemoryStore {
    /// `member_upsert`: unconditional replace of incarnation and
    /// address, expiry extended to `now() + ttl`.
    async fn heartbeat(&self, me: &NodeIdentity, ttl: Duration) -> Result<()> {
        let member = Member::of(me, &self.address);
        let expires_at = Instant::now() + ttl;
        let mut tables = self.lock();
        match tables
            .members
            .iter_mut()
            .find(|(m, _)| m.node_id == member.node_id)
        {
            Some(row) => {
                row.0 = member;
                row.1 = expires_at;
            }
            None => tables.members.push((member, expires_at)),
        }
        Ok(())
    }

    /// Live rows only (`expires_at > now()`), ordered by node id as the
    /// `members` statement's `ORDER BY` (the content-hashed view needs
    /// one deterministic input order across nodes).
    async fn members(&self) -> Result<Vec<Member>> {
        let now = Instant::now();
        let mut live: Vec<Member> = self
            .lock()
            .members
            .iter()
            .filter(|(_, expires_at)| *expires_at > now)
            .map(|(m, _)| m.clone())
            .collect();
        live.sort_unstable();
        Ok(live)
    }

    /// `leave`: delete guarded by the `(name, boot_id)` pair — a zombie
    /// incarnation cannot remove its successor's row.
    async fn leave(&self, me: &NodeIdentity) -> Result<()> {
        let boot_id = me.boot_id().to_string();
        let mut tables = self.lock();
        tables
            .members
            .retain(|(m, _)| !(m.node_id == me.node_id() && m.boot_id == boot_id));
        Ok(())
    }
}

#[async_trait]
impl LeaseStore for MemoryStore {
    /// `lease_try_acquire`: absent → epoch 1; the conflict is passed
    /// when the row is expired **or** this incarnation holds it (a live
    /// foreign incarnation matches nothing → `None`); the epoch bumps on
    /// a boot-id change only — re-acquiring one's own expired row keeps
    /// it (no second token proves the gap).
    async fn try_acquire(
        &self,
        target: &TargetId,
        me: &NodeIdentity,
        ttl: Duration,
    ) -> Result<Option<Epoch>> {
        let now = Instant::now();
        let boot_id = me.boot_id().to_string();
        let mut tables = self.lock();
        if let Some(row) = tables.leases.iter_mut().find(|r| &r.0 == target) {
            let (_, row_node, row_boot, row_epoch, row_expires) = row;
            if *row_expires > now && *row_boot != boot_id {
                return Ok(None);
            }
            if *row_boot != boot_id {
                *row_epoch += 1;
            }
            *row_node = me.node_id().to_owned();
            *row_boot = boot_id;
            *row_expires = now + ttl;
            Ok(Some(*row_epoch))
        } else {
            tables.leases.push((
                target.clone(),
                me.node_id().to_owned(),
                boot_id,
                1,
                now + ttl,
            ));
            Ok(Some(1))
        }
    }

    /// `lease_renew`: batch refresh for the holder pair, **no expiry
    /// guard** (an expired-but-not-stolen row revives without an epoch
    /// bump); returns only the matched targets in caller order —
    /// anything missing was stolen and must halt (§ 10).
    async fn renew(
        &self,
        me: &NodeIdentity,
        targets: &[TargetId],
        ttl: Duration,
    ) -> Result<Vec<TargetId>> {
        if targets.is_empty() {
            return Ok(Vec::new());
        }
        let expires_at = Instant::now() + ttl;
        let boot_id = me.boot_id().to_string();
        let wanted: HashSet<&TargetId> = targets.iter().collect();
        let mut held = HashSet::new();
        {
            let mut tables = self.lock();
            for row in tables.leases.iter_mut() {
                if row.1 == me.node_id() && row.2 == boot_id && wanted.contains(&row.0) {
                    row.4 = expires_at;
                    held.insert(row.0.clone());
                }
            }
        }
        Ok(targets
            .iter()
            .filter(|target| held.contains(target))
            .cloned()
            .collect())
    }

    /// `lease_release`: expire, keep the row (epoch lineage stays
    /// monotonic for the next holder's bump); guarded to the holder pair.
    async fn release(&self, target: &TargetId, me: &NodeIdentity) -> Result<()> {
        let now = Instant::now();
        let mut tables = self.lock();
        if let Some(row) = tables
            .leases
            .iter_mut()
            .find(|r| &r.0 == target && r.1 == me.node_id() && r.2 == me.boot_id().to_string())
        {
            row.4 = now;
        }
        Ok(())
    }

    /// `lease_release_all`: expire every row of this holder, keeping
    /// them (crash/shutdown sweep).
    async fn release_all(&self, me: &NodeIdentity) -> Result<()> {
        let now = Instant::now();
        let boot_id = me.boot_id().to_string();
        let mut tables = self.lock();
        for row in tables.leases.iter_mut() {
            if row.1 == me.node_id() && row.2 == boot_id {
                row.4 = now;
            }
        }
        Ok(())
    }
}
