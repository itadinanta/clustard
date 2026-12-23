//! The **node lease table**: who is alive (DESIGN § 5, `[verified-in-rnkr]`).
//! Ported from rnkr-rs `rnkr-cluster/src/store.rs` as
//! `MembershipTableStore` → [`MembershipStore`].
//!
//! Liveness is **store-side time**, not a version — rows expire by TTL,
//! node clocks never enter the protocol, so the member set can change
//! *without writes* and view identity is a locally computed content hash
//! ([`ClusterView`](crate::ClusterView)), never a stored generation
//! (R-MEM-1/4). The per-target lease table lives in
//! [`crate::mapping::LeaseStore`]; one backend type implements both
//! traits (parent ADR-0001 "D1 refinement").

use std::time::Duration;

use async_trait::async_trait;

use crate::core::{NodeIdentity, Result};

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
            node_id: me.node_id().to_owned(),
            boot_id: me.boot_id().to_string(),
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
