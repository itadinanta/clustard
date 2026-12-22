//! The persistence seam for cluster coordination: **two traits**, one
//! implementation type per backend implementing both (parent ADR-0001 "D1
//! refinement", DESIGN § 5). Ported from rnkr-rs `rnkr-cluster/src/store.rs`
//! and generalized: `BoardKey` → [`TargetId`], `MembershipTableStore` →
//! [`MembershipStore`], `LeaderboardLeaseStore` → [`LeaseStore`].
//!
//! All expiry is **store-side** (`now()` / row TTL) — node clocks never
//! enter the protocol. Implementations: [`StubStore`](crate::StubStore)
//! (single-node), `PostgresStore` (feature `postgres`, Stage 3), and a
//! shared `MemoryStore` behind feature `test-util` for multi-node
//! in-process tests.
//!
//! The two tables: the **membership table** is the cluster topology — one
//! row per live node, liveness by store-side TTL (a node lease, not a
//! version); the **lease table** keys per-target exclusivity by
//! `TargetId` for non-ephemeral targets under `Ownership::Exclusive`
//! (DESIGN § 10). Ephemeral targets are **never** written here (R-PLC-10,
//! owner ruling 2026-12-22).

use std::time::Duration;

use async_trait::async_trait;

use crate::error::Result;
use crate::identity::NodeIdentity;
use crate::target::TargetId;

/// Per-target fencing epoch: the only ordered token in the cluster
/// (monotonic `i64`, bumped by the store **only on a lease holder
/// change**). Surfaced to the application as `MsgCtx::epoch` so apps can
/// stamp their own durable state (rnkr-rs: WAL fencing; parent ADR-0001
/// D4).
pub type Epoch = i64;

/// One live membership row: a member **name**, its current **incarnation**
/// and the peer-reachable **address** the fabric dials. Liveness itself
/// is the store-side TTL and never part of the row.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Member {
    /// Stable node name.
    pub node_id: String,
    /// Current incarnation, in its storage (text) representation.
    pub boot_id: String,
    /// Peer transport address (`host:port`).
    pub address: String,
}

impl Member {
    /// Row for `me` advertising `address`.
    pub fn of(me: &NodeIdentity, address: &str) -> Self {
        Self {
            node_id: me.name.clone(),
            boot_id: me.boot_id.to_string(),
            address: address.to_owned(),
        }
    }
}

/// Who is alive: liveness is **time**, not a version — rows expire by
/// store-side TTL, so the member set can change *without writes* and view
/// identity is a locally computed content hash
/// ([`ClusterView`](crate::ClusterView)), never a stored generation
/// (R-MEM-1/4).
#[async_trait]
pub trait MembershipStore: Send + Sync {
    /// Upsert `me`'s row (name, boot id, the node's configured advertise
    /// address), extending its liveness to store-`now() + ttl`. Called
    /// every poll interval by each live node.
    async fn heartbeat(&self, me: &NodeIdentity, ttl: Duration) -> Result<()>;

    /// The rows of all live members, expiry filtered **store-side**.
    async fn members(&self) -> Result<Vec<Member>>;

    /// Delete `me`'s row (graceful leave; TTL expiry is the crash path).
    async fn leave(&self, me: &NodeIdentity) -> Result<()>;
}

/// Per-target writer exclusion under `Ownership::Exclusive` (DESIGN § 10):
/// at most one holder at any instant, enforced by the store's conditional
/// write, not by node cooperation. Holder identity is the pair
/// `(node_id, boot_id)` — an incarnation, so the same name re-acquiring
/// after a restart is a holder change (epoch bump), and a stalled old
/// incarnation's renewals match nothing (parent ADR-0001 D4).
///
/// Governs **domain targets only**: ephemeral ids never touch this table
/// (R-PLC-10).
#[async_trait]
pub trait LeaseStore: Send + Sync {
    /// Acquire or renew `target`'s lease for `me`: succeeds when the row
    /// is absent, expired, or already held by this incarnation (single
    /// conditional write — check-then-set would race). Returns the epoch
    /// to stamp writes with, or `None` when a different incarnation holds
    /// the lease. The epoch bumps only on a holder change.
    async fn try_acquire(
        &self,
        target: &TargetId,
        me: &NodeIdentity,
        ttl: Duration,
    ) -> Result<Option<Epoch>>;

    /// Batch-renew `targets`' leases to store-`now() + ttl` while `me`
    /// still holds them. Returns the subset still held — targets whose
    /// renewal matched no row are lost and must halt (unload, § 10) until
    /// re-acquired.
    async fn renew(
        &self,
        me: &NodeIdentity,
        targets: &[TargetId],
        ttl: Duration,
    ) -> Result<Vec<TargetId>>;

    /// Release `target` if held by `me` (target unload). Release expires
    /// the lease immediately but **keeps the row and its epoch**: the
    /// fencing epoch is monotonic per target (parent ADR-0001 D4), so the
    /// next acquire must bump the surviving epoch rather than restart the
    /// lineage at 1.
    async fn release(&self, target: &TargetId, me: &NodeIdentity) -> Result<()>;

    /// Release every lease held by `me` (graceful shutdown), same
    /// expire-keep-row semantics as [`release`](Self::release).
    async fn release_all(&self, me: &NodeIdentity) -> Result<()>;
}
