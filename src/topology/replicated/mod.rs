//! [`ReplicatedStore`] — the gossip backend (DESIGN § 21): an
//! in-memory replica of the membership projection and the lease table
//! on every node, converged by foca SWIM (clustard ADR-0001) plus a
//! periodic digest pull, with **no external store**.
//!
//! It implements the same trait pair as the store backends
//! ([`MembershipStore`] + [`LeaseStore`]), so the poll loop,
//! `ClusterView`, placement, activation and delivery are untouched —
//! the seam is the trait pair, not the store. The machinery splits by
//! plane: [`swim`](self::swim) owns the foca engine and the
//! membership projection, [`service`](self::service) the gossip
//! listener and connections, [`state`](self::state) the lease replica,
//! [`seeds`](self::seeds) the join loop.
//!
//! The § 21.1 trade, stated plainly: lease decisions are made against
//! a **locally converged** view, not one authoritative CAS point. Two
//! split views may grant the same target concurrently (each sees
//! itself as placement owner and an absent/expired row); the LWW
//! merge resolves it deterministically to the greater boot id, and the
//! epoch lineage stays monotonic. Exclusive-mode adopters must pair
//! this backend with application-level fencing (generation checks on
//! the app's own durable writes).

mod seeds;
mod service;
mod state;
mod swim;

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};

use crate::{
    core::{Error, NodeIdentity, ReplicatedConfig, Result, TargetId},
    mapping::{ClusterView, Epoch, LeaseStore},
    serialization::replicated::write_lease_row,
    topology::{Member, MembershipStore},
};

pub use seeds::{SeedResolver, SystemSeedResolver};

use seeds::join_loop;
use service::GossipService;
use state::LeaseReplica;
use swim::{LEAVE_ACK_BUDGET, SwarmId, SwimEvent, SwimShared, spawn_swim_loop};

/// The replicated backend: bind once, drop-in for the store trait
/// pair. Requires [`Config::transport`] to be a real listener — the
/// fabric routes to peer addresses from the projection, there is no
/// in-process shortcut (§ 21).
///
/// [`Config::transport`]: crate::Config
pub struct ReplicatedStore {
    /// The gossip listener + dial pool (also the source of the
    /// resolved `gossip_addr` stamped into the swarm identity).
    service: Arc<GossipService>,
    /// Membership projection + joined/left flags, owned by the swim
    /// loop, read by the poll loop.
    shared: Arc<SwimShared>,
    /// The lease replica (every node a full copy).
    replica: Arc<Mutex<LeaseReplica>>,
    /// The swim loop's command channel (payloads arrive via the
    /// service; commands from here).
    swim: mpsc::Sender<SwimEvent>,
    cfg: ReplicatedConfig,
    /// The seed-resolution seam (test-injectable; default
    /// [`SystemSeedResolver`]).
    resolver: Arc<dyn SeedResolver>,
    self_id: SwarmId,
}

impl ReplicatedStore {
    /// Bind the gossip listener (`cfg.gossip_addr`; `:0` resolves) and
    /// spawn the swim loop, the seed join loop and the lease
    /// anti-entropy driver. `me.address()` must be the **resolved**
    /// fabric address (the value peers route to; the node builder
    /// binds the fabric listener before the store, so it is).
    pub async fn bind(me: &NodeIdentity, cfg: ReplicatedConfig) -> Result<Arc<Self>> {
        Self::bind_with_resolver(me, cfg, Arc::new(SystemSeedResolver)).await
    }

    /// Like [`bind`](Self::bind) with an injected seed name-resolution
    /// seam (tests hand fixed address lists; § 21.5 keeps DNS out of
    /// the determinism path).
    pub async fn bind_with_resolver(
        me: &NodeIdentity,
        cfg: ReplicatedConfig,
        resolver: Arc<dyn SeedResolver>,
    ) -> Result<Arc<Self>> {
        cfg.validate()?;
        let fabric: SocketAddr = me
            .address()
            .parse()
            .map_err(|e| Error::Config(format!("fabric advertise address: {e}")))?;
        if cfg.gossip_addr == fabric {
            return Err(Error::Config(
                "gossip_addr must differ from the fabric advertise address".into(),
            ));
        }
        let replica = Arc::new(Mutex::new(LeaseReplica::default()));
        let shared = SwimShared::new();
        let (swim_tx, swim_rx) = mpsc::channel::<SwimEvent>(256);

        // Bind the gossip listener first: the swarm identity carries
        // the resolved address (`:0` case; an unspecified bind is
        // surfaced as the fabric host — see `concrete_local`).
        let service = GossipService::bind(
            me,
            cfg.gossip_addr,
            fabric,
            Duration::from_secs(5),
            swim_tx.clone(),
            Arc::clone(&replica),
            Arc::clone(&shared),
        )
        .await?;
        let gossip = service.local_addr();
        let self_id = SwarmId::of(me, gossip, fabric);
        shared.set_self(self_id.clone());

        // The swim loop, wired to the service for sends.
        let svc_send = {
            let service = Arc::clone(&service);
            move |to: SwarmId, payload: &[u8]| service.send_swim(to.gossip, payload.to_vec())
        };
        spawn_swim_loop(
            self_id.clone(),
            &cfg,
            Arc::clone(&replica),
            Arc::clone(&shared),
            svc_send,
            swim_tx.clone(),
            swim_rx,
        );

        let store = Arc::new(Self {
            service,
            shared,
            replica,
            swim: swim_tx.clone(),
            cfg: cfg.clone(),
            resolver,
            self_id,
        });
        tokio::spawn(join_loop(
            cfg.seeds.clone(),
            Arc::clone(&store.resolver),
            Arc::clone(&store.shared),
            swim_tx.clone(),
            cfg.clone(),
        ));
        tokio::spawn(anti_entropy(
            Arc::clone(&store.service),
            Arc::clone(&store.shared),
            Arc::clone(&store.replica),
            swim_tx,
            cfg,
        ));
        Ok(store)
    }

    /// The resolved gossip listen address (what goes into `seeds`).
    pub fn gossip_addr(&self) -> SocketAddr {
        self.service.local_addr()
    }

    /// Whether this node is a member of a running cluster (foca
    /// `Active`): false while alone/bootstrap, true once a peer has
    /// acknowledged us. Being false is not a mode — the join loop keeps
    /// polling and the gossip listener keeps serving (§ 21.5), so
    /// late-appearing seeds and peer-initiated onboarding both still
    /// converge.
    pub fn is_joined(&self) -> bool {
        self.shared.is_joined()
    }

    /// Fail fast once the cluster has declared us Down and we removed
    /// ourselves (§ 21.5): every store operation errors until the
    /// supervisor restarts the process with a fresh boot id.
    fn check_membership(&self) -> Result<()> {
        if self.shared.is_left() {
            return Err(Error::LeftCluster(
                "gossip: declared Down by the cluster; restart to re-join".into(),
            ));
        }
        Ok(())
    }

    /// The current membership projection (one row per live member
    /// name, self included, sorted).
    fn projection(&self) -> Vec<Member> {
        self.shared.rows()
    }

    /// § 21.3 placement gate: `target`'s lease decisions belong to
    /// this node iff HRW places it on us in our current view. A stale
    /// view can let two sides both pass (§ 21.1); the merge resolves.
    fn is_owner(&self, target: &TargetId) -> bool {
        let view = ClusterView::new(self.projection());
        view.owner(target)
            .is_some_and(|m| m.node_id == *self.self_id.name)
    }

    /// Queue a locally mutated row for foca broadcast dissemination.
    fn broadcast_row(&self, row: &crate::serialization::replicated::WireLeaseRow) {
        let mut buf = Vec::new();
        write_lease_row(&mut buf, row);
        if self.swim.try_send(SwimEvent::Broadcast(buf)).is_err() {
            tracing::debug!("swim loop gone; lease broadcast dropped");
        }
    }
}

#[async_trait]
impl MembershipStore for ReplicatedStore {
    /// **No-op** (§ 21.2): liveness is carried by the SWIM protocol
    /// itself — a heartbeat write would add nothing the probe cycle
    /// doesn't already do. The poll loop calls it every tick; it stays
    /// cheap. Errors only after self-removal.
    async fn heartbeat(&self, _me: &NodeIdentity, _ttl: Duration) -> Result<()> {
        self.check_membership()
    }

    /// The membership projection (R-MEM-7: Alive ∪ Suspect are live
    /// rows; the swim loop rebuilds it after every event).
    async fn members(&self) -> Result<Vec<Member>> {
        self.check_membership()?;
        Ok(self.projection())
    }

    /// Graceful leave: announce Down over gossip. TTL-style — peers
    /// converge on the announcement (or the probe timeout if we crash
    /// before it lands).
    async fn leave(&self, _me: &NodeIdentity) -> Result<()> {
        self.shared.set_leaving();
        let (ack, flushed) = oneshot::channel();
        if self.swim.send(SwimEvent::Leave(ack)).await.is_ok() {
            // Bounded: the swim loop sleeps the flush window before
            // acking; a wedged loop must not hang the caller's
            // shutdown (peers fall back to suspicion detection).
            let _ = tokio::time::timeout(LEAVE_ACK_BUDGET, flushed).await;
        }
        Ok(())
    }
}

#[async_trait]
impl LeaseStore for ReplicatedStore {
    /// Acquire iff placement says the target is ours (§ 21.3):
    /// a non-owner must not write the table at all — its row would
    /// merge against the owner's fresher one anyway, and the gate
    /// keeps the grant path honest under ordinary (unpartitioned)
    /// operation. `Ok(None)` = not ours or a live foreign holder; the
    /// activation path turns that into a retryable refusal exactly
    /// like the store backends' failed CAS.
    async fn try_acquire(
        &self,
        target: &TargetId,
        me: &NodeIdentity,
        ttl: Duration,
    ) -> Result<Option<Epoch>> {
        self.check_membership()?;
        if !self.is_owner(target) {
            return Ok(None);
        }
        let now = tokio::time::Instant::now();
        let acquired = {
            let mut replica = self.replica.lock().expect("lease replica lock");
            replica.try_acquire(target.as_bytes(), me, ttl, now)
        };
        if let Some((epoch, row)) = &acquired {
            self.broadcast_row(row);
            tracing::debug!(epoch, "lease acquired (replicated)");
        }
        Ok(acquired.map(|(epoch, _)| epoch))
    }

    /// Batch renew of the still-held rows (each extension is
    /// re-broadcast — the broadcast path is the fast lane for lease
    /// freshness, the digest pull is the backstop).
    async fn renew(
        &self,
        me: &NodeIdentity,
        targets: &[TargetId],
        ttl: Duration,
    ) -> Result<Vec<TargetId>> {
        self.check_membership()?;
        let now = tokio::time::Instant::now();
        let (held, rows) = {
            let mut replica = self.replica.lock().expect("lease replica lock");
            replica.renew(me, targets, ttl, now)
        };
        for row in &rows {
            self.broadcast_row(row);
        }
        Ok(held)
    }

    /// Release: expire + tombstone locally, broadcast the tombstone so
    /// a stale live copy of our own row cannot resurrect anywhere
    /// (§ 21.3). A release of a row we don't hold is a no-opsuccess,
    /// as in the store backends.
    async fn release(&self, target: &TargetId, me: &NodeIdentity) -> Result<()> {
        self.check_membership()?;
        let now = tokio::time::Instant::now();
        let row = {
            let mut replica = self.replica.lock().expect("lease replica lock");
            replica.release(target.as_bytes(), me, self.cfg.swim_suspicion_timeout, now)
        };
        if let Some(row) = &row {
            self.broadcast_row(row);
        }
        Ok(())
    }

    /// Release every lease held by this incarnation (graceful
    /// shutdown path, before [`leave`](MembershipStore::leave)).
    async fn release_all(&self, me: &NodeIdentity) -> Result<()> {
        self.check_membership()?;
        let now = tokio::time::Instant::now();
        let rows = {
            let mut replica = self.replica.lock().expect("lease replica lock");
            replica.release_all(me, self.cfg.swim_suspicion_timeout, now)
        };
        for row in &rows {
            self.broadcast_row(row);
        }
        Ok(())
    }
}

impl Drop for ReplicatedStore {
    fn drop(&mut self) {
        // Best-effort orderly exit: the swim loop processes a queued
        // Leave before Shutdown drains it. (Callers doing a graceful
        // stop call `leave()` explicitly and get the flush ack; this
        // is the crash-of-the-owner-task path, nobody awaits.)
        self.shared.set_leaving();
        let _ = self.swim.try_send(SwimEvent::Leave(oneshot::channel().0));
        let _ = self.swim.try_send(SwimEvent::Shutdown);
    }
}

/// The lease anti-entropy driver (R-LSE-8, § 21.3): every
/// `anti_entropy_interval`, digest-pull a random projection peer; on a
/// differing hash merge the returned full table and re-disseminate
/// exactly the rows that changed our replica (so a newcomer's pull
/// feeds the rest of the cluster too). Also prunes gossip
/// connections to departed members (R-MEM-6).
async fn anti_entropy(
    service: Arc<GossipService>,
    shared: Arc<SwimShared>,
    replica: Arc<Mutex<LeaseReplica>>,
    swim: mpsc::Sender<SwimEvent>,
    cfg: ReplicatedConfig,
) {
    let mut ticker = tokio::time::interval(cfg.anti_entropy_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        if shared.is_left() || swim.is_closed() {
            return;
        }
        let peers = shared.anti_entropy_peers();
        // Keep the pool honest even without peers (nothing to ask,
        // but departed members' conns must close).
        service.close_stale(&peers);
        if peers.is_empty() {
            continue;
        }
        let peer = peers[pick(&peers)];
        let our_hash = {
            let mut replica = replica.lock().expect("lease replica lock");
            replica.digest(tokio::time::Instant::now()).0
        };
        let timeout = cfg.swim_interval * 3;
        match service.state_ask(peer, our_hash, timeout).await {
            Ok((their_hash, rows)) => {
                if their_hash == our_hash || rows.is_empty() {
                    continue;
                }
                let now = tokio::time::Instant::now();
                let changed: Vec<_> = {
                    let mut replica = replica.lock().expect("lease replica lock");
                    rows.iter()
                        .filter(|row| replica.merge(row, now))
                        .cloned()
                        .collect()
                };
                if !changed.is_empty() {
                    tracing::debug!(
                        peer = %peer, rows = rows.len(), merged = changed.len(),
                        "lease anti-entropy: merged and re-disseminating"
                    );
                    for row in &changed {
                        let mut buf = Vec::new();
                        write_lease_row(&mut buf, row);
                        if swim.send(SwimEvent::Broadcast(buf)).await.is_err() {
                            return;
                        }
                    }
                }
            }
            Err(err) => {
                tracing::debug!(%err, peer = %peer, "lease anti-entropy pull failed");
            }
        }
    }
}

/// Uniform random index (deterministic under seeded test rngs is not
/// needed here — the protocol is symmetric; `rand`'s fast path).
fn pick<T>(items: &[T]) -> usize {
    use rand::RngExt as _;
    rand::rng().random_range(0..items.len())
}
