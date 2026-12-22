//! The shared in-process store pair for **multi-node tests only** (DESIGN
//! § 5, feature `test-util`): a `Clone`able handle to one
//! `Arc`-behind-Mutex pair of tables (membership + leases) implementing
//! the same CAS/expiry/epoch semantics as the production stores, so the
//! integration suite runs ≥ 3 real nodes with real loopback TCP and no
//! external store (R-TST-3).
//!
//! Test-only: production seams stay Postgres (Stage 3) and Cassandra
//! (later) via the same trait pair.

#![allow(dead_code)] // scaffold: shared tables gain readers with the Stage 1 bodies.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;

use crate::{
    error::Result,
    identity::NodeIdentity,
    store::{Epoch, LeaseStore, Member, MembershipStore},
    target::TargetId,
};

/// Shared tables behind the handle; `Clone` hands out another view of the
/// **same** cluster state (multiple nodes = multiple clones).
#[derive(Clone)]
pub struct MemoryStore {
    tables: Arc<Mutex<Tables>>,
}

/// Membership + lease tables with store-side expiry. Time is a test
/// clock seam so expiry can be driven deterministically.
#[derive(Default)]
struct Tables {
    /// `node_id` → (row, expires-at).
    members: Vec<(Member, std::time::Instant)>,
    /// `target` → (holder node, holder boot, epoch, expires-at).
    leases: Vec<(TargetId, String, String, Epoch, std::time::Instant)>,
}

impl MemoryStore {
    /// A fresh, empty cluster state.
    pub fn new() -> Self {
        Self {
            tables: Arc::new(Mutex::new(Tables::default())),
        }
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl MembershipStore for MemoryStore {
    async fn heartbeat(&self, _me: &NodeIdentity, _ttl: Duration) -> Result<()> {
        todo!() // Stage 1: upsert the self-row, extend store-side expiry.
    }

    async fn members(&self) -> Result<Vec<Member>> {
        todo!() // Stage 1: filter expired store-side, sorted by node_id.
    }

    async fn leave(&self, _me: &NodeIdentity) -> Result<()> {
        todo!() // Stage 1: boot-guarded delete.
    }
}

#[async_trait]
impl LeaseStore for MemoryStore {
    async fn try_acquire(
        &self,
        _target: &TargetId,
        _me: &NodeIdentity,
        _ttl: Duration,
    ) -> Result<Option<Epoch>> {
        // Stage 1: the same single-CAS semantics as Postgres: absent /
        // expired / same-incarnation wins; holder change bumps the epoch.
        todo!()
    }

    async fn renew(
        &self,
        _me: &NodeIdentity,
        _targets: &[TargetId],
        _ttl: Duration,
    ) -> Result<Vec<TargetId>> {
        todo!() // Stage 1: return the still-held subset.
    }

    async fn release(&self, _target: &TargetId, _me: &NodeIdentity) -> Result<()> {
        todo!() // Stage 1: expire but keep the row (epoch monotonicity).
    }

    async fn release_all(&self, _me: &NodeIdentity) -> Result<()> {
        todo!() // Stage 1: same, for every held target.
    }
}
