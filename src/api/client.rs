//! The ask/tell [`Client`]: send path, pending-ask table, retries
//! (DESIGN § 7 send path, `[proposed]`).
//!
//! The client is only obtainable from a running node
//! ([`ClusterNode::client`](crate::ClusterNode::client)) — initialization
//! with id + boot id **is** the capability (R-ID-3). `from` must be a
//! target this node hosts: a domain id the view places here, or an
//! [`EphemeralTarget`](crate::EphemeralTarget) (valid by construction);
//! anything else fails with [`Error::NotHosted`](crate::Error::NotHosted)
//! before any network attempt (R-ID-4).
//!
//! Retries are sender-side and view-refreshed (R-MSG-4): on
//! `Nack(NotOwner)` / `Nack(Busy)` / timeout / connect failure, refresh
//! the view (await the next poll or force one), recompute the owner,
//! retry within the attempt budget — never Ok-and-lost.
//! `Nack(NotAccepted)` goes straight to the caller (no retry: an
//! app-level refusal plus deterministic placement makes elsewhere
//! pointless).

#![allow(dead_code)] // scaffold: send-path state gains users with the Stage 2 bodies.

use std::{collections::HashMap, sync::Arc};

use tokio::sync::{Mutex, RwLock};

use crate::{
    core::{NodeIdentity, Result, TargetId},
    mapping::ClusterView,
    routing::Registry,
    serialization::Frame,
    topology::Member,
    transport::PeerPool,
};

/// Ask/tell handle handed out by a running node (R-ID-3).
pub struct Client {
    /// This node's identity (capability basis).
    me: NodeIdentity,
    /// Shared with the node's poll loop; reads here, swaps on hash change.
    view: Arc<RwLock<ClusterView>>,
    /// One persistent connection per live peer (R-TRN-2).
    pool: PeerPool,
    /// Receive-path dispatch target (activation + mailbox).
    registry: std::sync::Arc<Registry>,
    /// Pending asks awaiting a routed `Response`, correlated by
    /// `(from target, msg_id)` — the table lives on the node hosting the
    /// `from` id; ids are unique per incarnation (§ 6).
    pending: Mutex<HashMap<(TargetId, u64), PendingAsk>>,
    /// Monotonic `msg_id` source, seeded from a boot random (§ 6).
    next_msg_id: std::sync::atomic::AtomicU64,
}

/// One in-flight ask: the waiter's oneshot (first response wins, later
/// duplicates discarded, R-MSG-6).
struct PendingAsk {
    tx: tokio::sync::oneshot::Sender<std::result::Result<Vec<u8>, crate::Error>>,
}

// Manual impl: the pool/registry/pending fields are not `Debug`
// (same pattern as rnkr-rs `ClusterLocator`).
impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// Deliver `from`, `target`, `payload`: placement → peer connection
    /// → `Ack` awaited (§ 7 send). Success = the receiving application
    /// took responsibility (R-MSG-4).
    pub async fn tell(&self, from: &TargetId, target: TargetId, payload: Vec<u8>) -> Result<()> {
        let _ = (from, target, payload);
        todo!()
    }

    /// Like [`tell`](Self::tell), then await the `Response` routed back
    /// to `from` (the reply destination **is** `from`, R-MSG-3);
    /// duplicates beyond the first are discarded (R-MSG-6).
    pub async fn ask(
        &self,
        from: &TargetId,
        target: TargetId,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let _ = (from, target, payload);
        todo!()
    }

    /// Sugar: allocate an ephemeral id internally, ask, drop the handle
    /// (§ 3.1, RAII).
    pub async fn ask_anon(&self, target: TargetId, payload: Vec<u8>) -> Result<Vec<u8>> {
        let _ = (target, payload);
        todo!()
    }

    /// Per-call ask timeout sugar: `client.ask_with(from, target,
    /// payload).timeout(d).await` — `d` must cover a cold activation
    /// (§ 12 validation pairs it with `activation_timeout`).
    pub fn ask_with<'a>(
        &'a self,
        from: &'a TargetId,
        target: TargetId,
        payload: Vec<u8>,
    ) -> AskBuilder<'a> {
        AskBuilder {
            client: self,
            from,
            target,
            payload,
        }
    }

    /// Receive-path hook for a routed `Response` frame (§ 7 receive):
    /// pending lookup by `(target(=request's from), msg_id)`;
    /// unknown/expired → discard quietly (late/duplicate/relocated
    /// ephemeral, R-MSG-7, R-PLC-10); known → resolve the waiter, first
    /// response wins (R-MSG-6).
    pub(crate) async fn on_response(&self, frame: Frame) {
        let _ = frame;
        todo!()
    }

    /// Resolve `owner`'s peer connection for a routed send: lazy dial
    /// through the pool (§ 7 send step 2).
    async fn peer_for(&self, owner: &Member) -> Result<()> {
        let _ = owner;
        todo!()
    }
}

/// Builder returned by [`Client::ask_with`]: per-call overrides, awaited
/// directly.
pub struct AskBuilder<'a> {
    client: &'a Client,
    from: &'a TargetId,
    target: TargetId,
    payload: Vec<u8>,
}

impl<'a> AskBuilder<'a> {
    /// Override the ask timeout for this call.
    pub fn timeout(self, _timeout: std::time::Duration) -> Self {
        // Stage 2: store the per-call deadline.
        self
    }
}

impl<'a> std::future::IntoFuture for AskBuilder<'a> {
    type Output = Result<Vec<u8>>;
    type IntoFuture =
        std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>>> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        // Stage 2: the ask send path with the per-call deadline.
        Box::pin(async move { todo!() })
    }
}
