//! The degenerate store pair for single-node deployments: one member
//! (self), every lease granted. Single-node and cluster share **one code
//! path** — HRW over the one-member view always says self and every
//! message is local (R-SNG-1; parent ADR-0001 "D1 refinement", DESIGN
//! § 5). Ported from rnkr-rs `rnkr-cluster/src/stub.rs`.
//!
//! With the stub the node must not depend on any TCP listener for correct
//! operation (R-SNG-2).

use std::{sync::Mutex, time::Duration};

use async_trait::async_trait;

use crate::{
    core::{NodeIdentity, Result, TargetId},
    mapping::{Epoch, LeaseStore},
    topology::{Member, MembershipStore},
};

/// The epoch the stub grants: stable at 1, there is no holder change to
/// fence against.
const STUB_EPOCH: Epoch = 1;

/// Both coordination traits implemented over process-local state:
/// `members()` returns self once [`heartbeat`](MembershipStore::heartbeat)
/// has run (mirroring a real store: rows exist because a node wrote one),
/// [`try_acquire`](LeaseStore::try_acquire) always succeeds at epoch
/// `STUB_EPOCH`, [`renew`](LeaseStore::renew) keeps every target,
/// [`release`](LeaseStore::release) and [`release_all`](LeaseStore::release_all)
/// are no-ops.
#[derive(Debug)]
pub struct StubStore {
    /// The node's peer address, stamped into the membership row.
    address: String,
    /// Self's live row: set by `heartbeat`, cleared by `leave`.
    live: Mutex<Option<Member>>,
}

impl StubStore {
    /// Stub store advertising `address` (the node's `advertise_addr`) in
    /// the membership row its heartbeats write.
    pub fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
            live: Mutex::new(None),
        }
    }
}

#[async_trait]
impl MembershipStore for StubStore {
    async fn heartbeat(&self, me: &NodeIdentity, _ttl: Duration) -> Result<()> {
        // The stub has no clock to expire rows: the row exists while
        // `live` holds it; `leave` removes it.
        *self.live.lock().expect("stub store lock") = Some(Member::of(me, &self.address));
        Ok(())
    }

    async fn members(&self) -> Result<Vec<Member>> {
        Ok(self
            .live
            .lock()
            .expect("stub store lock")
            .clone()
            .into_iter()
            .collect())
    }

    async fn leave(&self, me: &NodeIdentity) -> Result<()> {
        let mut live = self.live.lock().expect("stub store lock");
        if live.as_ref().is_some_and(|row| row.node_id == me.node_id()) {
            *live = None;
        }
        Ok(())
    }
}

#[async_trait]
impl LeaseStore for StubStore {
    async fn try_acquire(
        &self,
        _target: &TargetId,
        _me: &NodeIdentity,
        _ttl: Duration,
    ) -> Result<Option<Epoch>> {
        // Epoch-1 grants, R-SNG-1: there is no other holder to fence.
        Ok(Some(STUB_EPOCH))
    }

    async fn renew(
        &self,
        _me: &NodeIdentity,
        targets: &[TargetId],
        _ttl: Duration,
    ) -> Result<Vec<TargetId>> {
        // The stub never loses a lease: every target is still held.
        Ok(targets.to_vec())
    }

    async fn release(&self, _target: &TargetId, _me: &NodeIdentity) -> Result<()> {
        Ok(())
    }

    async fn release_all(&self, _me: &NodeIdentity) -> Result<()> {
        Ok(())
    }
}
