//! [`ClusterNode`]: the running cluster member — poll loop, lifecycle,
//! the factory seam's owner (DESIGN § 9 / § 11, `[proposed]`; poll loop
//! ported from rnkr-rs `ClusterLocator`, `[verified-in-rnkr]` mechanics).
//!
//! Start: first heartbeat, then the first view fetch (placeable before
//! serving), then spawn the loop. Per tick: heartbeat, members poll,
//! apply view on content-hash change (unload/release moved-away targets
//! via the registry, close departed peers), due batch lease renew
//! (lost → halt). The loop checks the stop flag at the **top** of each
//! iteration, not only via `watch::changed()` (the rnkr-rs hung-test
//! lesson).
//!
//! `shutdown()` = stop loop → stop accepting (Nack `NotAccepted`) →
//! drain or NACK inbound queue → `release_all` → `leave` → close peer
//! connections → drop pending asks with `Shutdown` (R-OPS-2).

#![allow(dead_code)] // scaffold: node wiring (poll loop, lifecycle) lands with the Stage 1/2 bodies.

use std::sync::Arc;

use tokio::sync::{Mutex, RwLock, watch};

use crate::{
    client::Client,
    config::Config,
    error::Result,
    identity::NodeIdentity,
    registry::{EphemeralTarget, Factory, Registry},
    store::{LeaseStore, MembershipStore},
    transport::{PeerPool, Transport},
    view::ClusterView,
};

/// Entry point for building a node: identity, advertise address, the
/// coordination stores, the app's factory, config →
/// [`start`](ClusterNodeBuilder::start) (DESIGN § 9).
#[derive(Default)]
pub struct ClusterNodeBuilder {
    identity: Option<NodeIdentity>,
    advertise_addr: Option<String>,
    membership: Option<Arc<dyn MembershipStore>>,
    leases: Option<Arc<dyn LeaseStore>>,
    factory: Option<Arc<dyn Factory>>,
    config: Config,
}

impl ClusterNodeBuilder {
    /// This node's identity (name from config/env — K8s `POD_NAME` via
    /// the downward API).
    pub fn identity(mut self, identity: NodeIdentity) -> Self {
        self.identity = Some(identity);
        self
    }

    /// The address peers dial, stamped into the membership row
    /// (`host:port`; pod IP:port on k8s).
    pub fn advertise_addr(mut self, addr: impl Into<String>) -> Self {
        self.advertise_addr = Some(addr.into());
        self
    }

    /// The coordination store pair (one backend type implements both,
    /// ADR-0001 D1 refinement): topology (membership table) and the
    /// non-ephemeral target lease table.
    pub fn stores(
        mut self,
        membership: Arc<dyn MembershipStore>,
        leases: Arc<dyn LeaseStore>,
    ) -> Self {
        self.membership = Some(membership);
        self.leases = Some(leases);
        self
    }

    /// The application's create-or-refuse callback (§ 9.1).
    pub fn factory(mut self, factory: Arc<dyn Factory>) -> Self {
        self.factory = Some(factory);
        self
    }

    /// Tunables (§ 12); [`Config::validate`] runs at `start`.
    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }

    /// Validate config, perform the first heartbeat + first view fetch,
    /// bind the peer listener, and spawn the poll loop (mirrors
    /// `ClusterLocator::start`, § 11).
    pub async fn start(self) -> Result<Arc<ClusterNode>> {
        todo!()
    }
}

/// A running cluster member.
pub struct ClusterNode {
    me: NodeIdentity,
    /// The address this node advertises in membership rows.
    advertise_addr: String,
    membership: Arc<dyn MembershipStore>,
    leases: Arc<dyn LeaseStore>,
    registry: Arc<Registry>,
    transport: Arc<dyn Transport>,
    pool: Arc<PeerPool>,
    /// Last applied view; sends read it, the poll loop swaps it on a
    /// content-hash change (R-MEM-4/5).
    view: Arc<RwLock<ClusterView>>,
    client: Arc<Client>,
    config: Config,
    /// Poll loop stop signal; `true` once shutdown began.
    stop: watch::Sender<bool>,
    loop_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

// Manual impl: the store/transport/factory fields are trait objects
// without `Debug` (ported from rnkr-rs `ClusterLocator`).
impl std::fmt::Debug for ClusterNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterNode")
            .field("me", &self.me)
            .field("advertise_addr", &self.advertise_addr)
            .finish_non_exhaustive()
    }
}

impl ClusterNode {
    /// Start building a node.
    pub fn builder() -> ClusterNodeBuilder {
        ClusterNodeBuilder::default()
    }

    /// This node's identity.
    pub fn identity(&self) -> &NodeIdentity {
        &self.me
    }

    /// The ask/tell handle for this node (the only way to obtain a
    /// `Client` — R-ID-3).
    pub fn client(&self) -> Arc<Client> {
        Arc::clone(&self.client)
    }

    /// A snapshot of the current view (poll-refreshed).
    pub async fn view(&self) -> ClusterView {
        self.view.read().await.clone()
    }

    /// Allocate a target id guaranteed to hash **here** under the
    /// current view (§ 3.1): pure placement, no store write, no peer
    /// message. The handle is RAII — dropping it unregisters. Ephemeral
    /// ids are never leased (R-PLC-10).
    pub async fn allocate(&self) -> Result<EphemeralTarget> {
        todo!() // Stage 2: registry.allocate(&self.view().await, &self.me).
    }

    /// Graceful shutdown, full sequence per DESIGN § 11 / R-OPS-2.
    pub async fn shutdown(&self) {
        todo!()
    }

    /// The poll loop body (§ 11): stop-flag first, then heartbeat →
    /// members poll → [`apply_view`](Self::apply_view) on hash change →
    /// due batch lease renew (lost → `registry.halt`).
    async fn poll_loop(&self) {
        todo!()
    }

    /// Swap the view and react (rnkr `apply_view` analogue): registry
    /// ephemeral move-out scan + release/unload of moved-away targets,
    /// close connections to departed members (R-MEM-6, § 3.1, § 10).
    async fn apply_view(&self, members: Vec<crate::store::Member>) {
        let _ = members;
        todo!()
    }
}
