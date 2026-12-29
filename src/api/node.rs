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

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use tokio::sync::{Mutex, RwLock, watch};

use crate::{
    api::Client,
    core::{Config, Error, NodeIdentity, Ownership, Result},
    mapping::{ClusterView, LeaseStore},
    routing::{EphemeralTarget, Factory, LeaseGate, Registry},
    topology::MembershipStore,
    transport::{LoopbackTransport, PeerConn, PeerPool, Router, TcpTransport, Transport},
};

/// Address stamped into the membership row when the loopback carrier runs
/// without an explicit `advertise_addr` (the carrier ignores it; the stub
/// store only needs *an* address).
const LOOPBACK_ADDR: &str = "loopback";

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
    /// Serve the fabric on in-process duplex streams instead of binding
    /// TCP (examples/benchmark spike, DESIGN § 8: the seam's single-node
    /// carrier, R-SNG-2).
    loopback: bool,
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

    /// Serve the fabric over **in-process duplex streams** instead of a
    /// TCP listener (the `Transport` seam's single-node carrier:
    /// examples/benchmark spike; frames run the full codec + handshake path
    /// without sockets, and the node needs no listener, R-SNG-2). The
    /// default is TCP on the advertise address.
    pub fn loopback_transport(mut self) -> Self {
        self.loopback = true;
        self
    }

    /// Validate config, perform the first heartbeat + first view fetch,
    /// bind the peer listener, and spawn the poll loop (mirrors
    /// `ClusterLocator::start`, § 11).
    pub async fn start(self) -> Result<Arc<ClusterNode>> {
        self.config.validate()?;
        let me = self
            .identity
            .ok_or_else(|| Error::Config("builder needs .identity(..)".into()))?;
        let membership = self
            .membership
            .ok_or_else(|| Error::Config("builder needs .stores(..)".into()))?;
        let leases = self
            .leases
            .ok_or_else(|| Error::Config("builder needs .stores(..)".into()))?;
        let factory = self
            .factory
            .ok_or_else(|| Error::Config("builder needs .factory(..)".into()))?;

        // Establishment seam: the single-node carrier or TCP on the
        // advertise address (the actually-bound address is what peers
        // dial, `:0` resolves here).
        let (transport, advertise_addr): (Arc<dyn Transport>, String) = if self.loopback {
            (
                Arc::new(LoopbackTransport::new()),
                self.advertise_addr
                    .unwrap_or_else(|| LOOPBACK_ADDR.to_owned()),
            )
        } else {
            let requested = self.advertise_addr.ok_or_else(|| {
                Error::Config("advertise_addr required unless loopback_transport()".into())
            })?;
            let tcp = TcpTransport::bind(&requested, self.config.connect_timeout).await?;
            let bound = tcp.local_addr()?;
            (Arc::new(tcp), bound)
        };

        // First heartbeat, then the first view fetch: placement must be
        // answerable before the node serves (§ 11, rnkr start order).
        membership
            .heartbeat(&me, self.config.membership_ttl)
            .await?;
        let members = membership.members().await?;
        let view = Arc::new(RwLock::new(ClusterView::new(members)));

        let (stop, stop_rx) = watch::channel(false);
        // `Exclusive` wires the § 10 lease gate into the registry
        // (placement re-check + pre-activation acquire, renewal,
        // loss/move-out halt with release); `View` — the default — never
        // touches the table. The gate shares the node's live view so the
        // activation re-check and the move-out scan consult one source.
        let gate = (self.config.ownership == Ownership::Exclusive).then(|| LeaseGate {
            store: Arc::clone(&leases),
            view: Arc::clone(&view),
        });
        let registry = Registry::new(factory, me.clone(), self.config, gate);
        let pool = PeerPool::new(Arc::clone(&transport));
        let client = Client::new(
            me.clone(),
            Arc::clone(&view),
            Arc::clone(&pool),
            Arc::clone(&registry),
            self.config,
            stop_rx.clone(),
        );
        let router = Arc::new(Router {
            me: me.clone(),
            config: self.config,
            view: Arc::clone(&view),
            registry: Arc::clone(&registry),
            client: Arc::clone(&client),
            shutting_down: AtomicBool::new(false),
            stop: stop_rx.clone(),
        });
        pool.set_router(&router);

        // Accept loop: inbound conns until the stop signal (R-SNG-2: with
        // the loopback carrier this is the node's own dial queue).
        {
            let transport = Arc::clone(&transport);
            let router = Arc::clone(&router);
            let mut stop = stop_rx.clone();
            tokio::spawn(async move {
                loop {
                    if *stop.borrow_and_update() {
                        break;
                    }
                    tokio::select! { biased;
                        _ = stop.wait_for(|stopping| *stopping) => break,
                        inbound = transport.accept() => match inbound {
                            Ok(stream) => {
                                let router = Arc::clone(&router);
                                // `accepted` drives the conn to
                                // completion: EOF or the node's stop
                                // signal ends it; nothing else holds
                                // the conn (§ 8).
                                tokio::spawn(async move {
                                    PeerConn::accepted(stream, router).await;
                                });
                            }
                            Err(err) => {
                                tracing::debug!(%err, "accept failed; stopping accept loop");
                                break;
                            }
                        },
                    }
                }
            });
        }
        let loop_handle = spawn_poll_loop(
            me.clone(),
            Arc::clone(&membership),
            Arc::clone(&view),
            Arc::clone(&registry),
            Arc::clone(&pool),
            self.config,
            stop_rx,
        );

        Ok(Arc::new(ClusterNode {
            me,
            advertise_addr,
            membership,
            leases,
            registry,
            pool,
            view,
            client,
            config: self.config,
            router,
            stop,
            loop_handle: Mutex::new(Some(loop_handle)),
        }))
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
    pool: Arc<PeerPool>,
    /// Last applied view; sends read it, the poll loop swaps it on a
    /// content-hash change (R-MEM-4/5).
    view: Arc<RwLock<ClusterView>>,
    client: Arc<Client>,
    config: Config,
    /// The receive-path router (shutdown flips its stop-accepting flag).
    router: Arc<Router>,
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
        let view = self.view.read().await;
        self.registry.allocate(&view, &self.me).await
    }

    /// Graceful shutdown, full sequence per DESIGN § 11 / R-OPS-2.
    pub async fn shutdown(&self) {
        // Stop the poll loop first, then refuse new inbound (§ 11
        // stop-accepting: queued frames get `NotAccepted` Nacks).
        let _ = self.stop.send(true);
        self.router.shutting_down.store(true, Ordering::Relaxed);
        // Inbound queues are drained unwritten / NACKed, not executed
        // (the spike takes the NACK side of § 11's drain-or-NACK).
        self.registry.shutdown().await;
        self.client.fail_pending().await;
        if let Err(err) = self.leases.release_all(&self.me).await {
            tracing::warn!(%err, "lease release_all failed");
        }
        if let Err(err) = self.membership.leave(&self.me).await {
            tracing::warn!(%err, "membership leave failed");
        }
        self.pool.close_all();
        if let Some(handle) = self.loop_handle.lock().await.take() {
            // The loop selects on the stop signal, so this resolves
            // within one await point; the bound is belt-and-braces.
            let _ = tokio::time::timeout(self.config.poll_interval.saturating_mul(2), handle).await;
        }
        tracing::debug!(node = %self.me, "node shut down");
    }
}

/// The poll loop (§ 11), owned by its task: cloned handles, stop signal.
/// Per tick: heartbeat → members poll → [`apply_view`] on content-hash
/// change. Under `Ownership::Exclusive` a second, dedicated interval
/// (§ 10, `lease_renew`) batch-renews the registry's held leases
/// (lost → halt + release); under `View` that arm is inert and nothing
/// is held.
fn spawn_poll_loop(
    me: NodeIdentity,
    membership: Arc<dyn MembershipStore>,
    view: Arc<RwLock<ClusterView>>,
    registry: Arc<Registry>,
    pool: Arc<PeerPool>,
    config: Config,
    mut stop: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(config.poll_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // The lease-renewal schedule rides the poll-loop task on its own
        // interval (§ 10); unarmed (`View`) the arm never completes.
        let mut renewal = (config.ownership == Ownership::Exclusive).then(|| {
            let mut interval = tokio::time::interval(config.lease_renew);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval
        });
        loop {
            // Stop flag at the TOP of the iteration, not only via the
            // wait (rnkr-rs hung-test lesson: a `changed()`-only loop
            // misses a stop that fired mid-tick).
            if *stop.borrow_and_update() {
                break;
            }
            let mut renewed = false;
            tokio::select! { biased;
                _ = stop.wait_for(|stopping| *stopping) => break,
                _ = renewal_tick(&mut renewal) => renewed = true,
                _ = ticker.tick() => {}
            }
            // The renewal body runs after the select: the other arms'
            // outputs (`watch::Ref`) are not `Send` across it.
            if renewed {
                registry.renew_held().await;
            }
            if let Err(err) = membership.heartbeat(&me, config.membership_ttl).await {
                // Store flakiness must not drop the placement basis:
                // keep the last view (R-MEM-5).
                tracing::warn!(%err, "heartbeat failed; keeping last view");
            }
            match membership.members().await {
                Ok(members) => {
                    let new_view = ClusterView::new(members);
                    let changed = view.read().await.content_hash() != new_view.content_hash();
                    if changed {
                        apply_view(&me, &view, &registry, &pool, new_view).await;
                    }
                }
                Err(err) => {
                    tracing::warn!(%err, "members poll failed; keeping last view");
                }
            }
        }
        tracing::debug!("poll loop stopped");
    })
}

/// Tick the lease-renewal interval: parks forever (`pending`) when the
/// schedule is unarmed (`View`), so the select arm simply never
/// completes and the arm's body never runs.
async fn renewal_tick(renewal: &mut Option<tokio::time::Interval>) {
    match renewal {
        Some(interval) => {
            interval.tick().await;
        }
        None => std::future::pending().await,
    }
}

/// Swap the view and react (rnkr `apply_view` analogue): registry
/// ephemeral move-out scan, then the swap, then close connections to
/// departed members (R-MEM-6, § 3.1, § 10). Topology changes — members
/// appearing, disappearing, or reappearing under a new boot id — are
/// journalled at INFO with the total node count of the new view (self's
/// first appearance in its own view is not a change and stays silent).
async fn apply_view(
    me: &NodeIdentity,
    view: &Arc<RwLock<ClusterView>>,
    registry: &Arc<Registry>,
    pool: &Arc<PeerPool>,
    new_view: ClusterView,
) {
    // Total node count of the incoming view (self included), journalled
    // with every `topology:` line.
    let members_count = new_view.len();
    let departed: Vec<String> = {
        let current = view.read().await;
        let old: HashMap<&str, &str> = current
            .members()
            .iter()
            .map(|m| (m.node_id.as_str(), m.boot_id.as_str()))
            .collect();
        let live: HashSet<&str> = new_view
            .members()
            .iter()
            .map(|m| m.node_id.as_str())
            .collect();
        let departed: Vec<String> = current
            .members()
            .iter()
            .filter(|m| !live.contains(m.node_id.as_str()))
            .map(|m| m.node_id.clone())
            .collect();
        for m in new_view.members() {
            match old.get(m.node_id.as_str()) {
                // Self appearing in its own first view is boot, not a
                // join.
                None if m.node_id == me.node_id() => {}
                None => {
                    tracing::info!(
                        node = %m.node_id, address = %m.address, members_count,
                        "topology: member joined"
                    )
                }
                Some(boot) if boot != &m.boot_id => {
                    tracing::info!(
                        node = %m.node_id, old_boot = %boot, new_boot = %m.boot_id, members_count,
                        "topology: member restarted (new incarnation)"
                    )
                }
                Some(_) => {}
            }
        }
        departed
    };
    tracing::debug!(
        members_count,
        content_hash = new_view.content_hash(),
        "view change"
    );
    // Ephemeral move-out scan under the new view (§ 3.1) before the swap
    // so handlers racing on the old view cannot re-register.
    registry.apply_view(&new_view).await;
    *view.write().await = new_view;
    // The leased move-out pass (§ 10) runs **after** the swap: every
    // gate re-check from here on reads the new view, so a lease this
    // pass releases can never be silently re-acquired by a delivery
    // that pre-flighted under the old one.
    registry.move_out_leased().await;
    // Drop conns to nodes no longer in the view (R-MEM-6); their traffic
    // is gone, redial happens lazily if a row reappears.
    for name in departed {
        tracing::info!(peer = %name, members_count, "topology: member departed; closing peer connection");
        pool.close(&name);
    }
}
