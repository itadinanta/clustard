//! The degenerate store pair for single-node deployments: one member
//! (self), every lease granted. Single-node and cluster share **one code
//! path** — HRW over the one-member view always says self and every
//! message is local (R-SNG-1; parent ADR-0001 "D1 refinement", DESIGN
//! § 5). Ported from rnkr-rs `rnkr-cluster/src/stub.rs`.
//!
//! With the stub the node must not depend on any TCP listener for correct
//! operation (R-SNG-2).

#![allow(dead_code)] // scaffold: stub state gains readers with the Stage 1 bodies.

use std::{sync::Mutex, time::Duration};

use async_trait::async_trait;

use crate::{
    error::Result,
    identity::NodeIdentity,
    store::{Epoch, LeaseStore, Member, MembershipStore},
    target::TargetId,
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
    async fn heartbeat(&self, _me: &NodeIdentity, _ttl: Duration) -> Result<()> {
        todo!() // Stage 1: stamp `Member::of(me, &self.address)` into `live`.
    }

    async fn members(&self) -> Result<Vec<Member>> {
        todo!() // Stage 1: `live` as a one-row (or empty) vec.
    }

    async fn leave(&self, _me: &NodeIdentity) -> Result<()> {
        todo!() // Stage 1: clear `live` if the row is mine.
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
        // Stage 1: always `Some(STUB_EPOCH)` — epoch-1 grants, R-SNG-1.
        todo!()
    }

    async fn renew(
        &self,
        _me: &NodeIdentity,
        _targets: &[TargetId],
        _ttl: Duration,
    ) -> Result<Vec<TargetId>> {
        todo!() // Stage 1: keep every target (return the input).
    }

    async fn release(&self, _target: &TargetId, _me: &NodeIdentity) -> Result<()> {
        todo!() // Stage 1: no-op.
    }

    async fn release_all(&self, _me: &NodeIdentity) -> Result<()> {
        todo!() // Stage 1: no-op.
    }
}
