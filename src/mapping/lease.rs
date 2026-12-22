//! The **target lease table**: per-target writer exclusion for
//! non-ephemeral targets (DESIGN § 10, `[verified-in-rnkr]` mechanics).
//! Ported from rnkr-rs `rnkr-cluster/src/store.rs` as
//! `LeaderboardLeaseStore` → [`LeaseStore`], generalized
//! `BoardKey` → [`TargetId`](crate::TargetId).
//!
//! The node lease table (topology) lives in
//! [`crate::topology::MembershipStore`]; one backend type implements
//! both traits (parent ADR-0001 "D1 refinement"), so the concrete
//! implementations live beside the backends in [`crate::topology`].

use std::time::Duration;

use async_trait::async_trait;

use crate::core::{NodeIdentity, Result, TargetId};

/// Per-target fencing epoch: the only ordered token in the cluster
/// (monotonic `i64`, bumped by the store **only on a lease holder
/// change**). Surfaced to the application as `MsgCtx::epoch` so apps can
/// stamp their own durable state (rnkr-rs: WAL fencing; parent ADR-0001
/// D4).
pub type Epoch = i64;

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
