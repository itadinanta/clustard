//! Routing messages to targets: the live-target registry, the activation
//! factory seam and the ephemeral registry (DESIGN § 9 / § 9.1,
//! `[proposed]`).
//!
//! Each node keeps `target bytes → mailbox` (bounded `mpsc` + one handler
//! task): the **single writer per target** (R-MSG-11) — exactly one task
//! processes a live target's mailbox, the rnkr-rs single-owner-task
//! invariant (parent ADR-0004) arriving as a library property. Not an
//! ordering guarantee across the network (R-MSG-10).
//!
//! The seam is a virtual-actor model (HRW placement ≈ Akka Cluster
//! Sharding's shard allocation, activation ≈ entity spawn, mailbox ≈
//! actor mailbox, halt-unload ≈ supervision); the **model is adopted,
//! the actix dependency is not** (Q7, DESIGN § 9.1).

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    },
};

use async_trait::async_trait;
use tokio::{
    sync::{Mutex, RwLock, mpsc, oneshot, watch},
    task::JoinHandle,
};

use crate::{
    Config,
    core::{Error, NodeIdentity, Result, TargetId},
    mapping::{ClusterView, Epoch, LeaseStore},
};

/// The application's create-or-refuse callback (DESIGN § 9.1, R-PLC-11).
///
/// The factory sees **all** owned target bytes — including foreign-shaped
/// ids (stale ephemeral, spoofed) — and must refuse what it must not
/// create (§ 3.1): frame domain targets with a distinguishing prefix or
/// tag byte so `activate` can tell them apart.
#[async_trait]
pub trait Factory: Send + Sync + 'static {
    /// First message for a target this node owns but has not activated:
    /// create or load it (single-flight per target, under the activation
    /// timeout), or `None` to refuse — the message is dropped with
    /// non-retryable `NotAccepted` (R-PLC-12).
    async fn activate(&self, target: TargetId) -> Option<Arc<dyn Target>>;
}

/// A live target's message handler: one instance per target, driven by
/// exactly one mailbox task (R-MSG-11).
#[async_trait]
pub trait Target: Send + Sync + 'static {
    /// Fire-and-forget message. `Err` is not representable: a tell is
    /// already acked at mailbox-queue time (R-MSG-4).
    async fn tell(self: Arc<Self>, ctx: MsgCtx, payload: Vec<u8>);

    /// Request/answer. The `Err` payload is diagnostic bytes carried
    /// in `Answer(status=Error)`. A panic is isolated: the task stops,
    /// the registry entry is removed, the next message re-activates
    /// (§ 9.1 halt-unload).
    async fn ask(
        self: Arc<Self>,
        ctx: MsgCtx,
        payload: Vec<u8>,
    ) -> std::result::Result<Vec<u8>, Vec<u8>>;
}

/// Per-message delivery context handed to the target (§ 9.1, R-MSG-9).
#[derive(Debug, Clone)]
pub struct MsgCtx {
    /// The sending party's target id. Routing metadata, **not
    /// authenticated** under v1 plaintext (§ 8, Q5).
    pub from: Option<TargetId>,
    /// The exchange id (echoed by the answer).
    pub msg_id: u64,
    /// The held lease epoch while `Ownership::Exclusive` grants one
    /// (§ 10) — the app's fencing stamp; `None` otherwise.
    pub epoch: Option<Epoch>,
}

/// One message in flight to a mailbox: ask carries the oneshot the
/// dispatch resolves into the `Answer` frame; tell does not.
pub(crate) struct Envelope {
    pub(crate) ctx: MsgCtx,
    pub(crate) payload: Vec<u8>,
    pub(crate) respond: Option<oneshot::Sender<std::result::Result<Vec<u8>, Vec<u8>>>>,
}

/// A live target: its bounded mailbox plus the single handler task.
pub(crate) struct Mailbox {
    tx: mpsc::Sender<Envelope>,
    /// The lease epoch granted when this mailbox was activated under the
    /// gate (§ 10); `None` in `View` mode and for ephemeral ids (never
    /// leased, R-PLC-10). Also the marker for "this mailbox holds a
    /// lease" — renewal, move-out and release act on `Some(_)` entries.
    epoch: Option<Epoch>,
    /// Kept so the entry owns its task's identity for future drain use;
    /// dropping the mailbox lets the task finish its current message and
    /// end (§ 11), it is never aborted mid-handler.
    #[allow(dead_code)]
    handle: JoinHandle<()>,
}

/// An ephemeral reply target allocated on this node (DESIGN § 3.1):
/// the id hashes here under the allocating view; **RAII** — dropping
/// the handle unregisters it from the ephemeral registry.
///
/// Never leased (R-PLC-10, owner ruling 2026-12-22): coordination-free
/// by design. If a view change moves the id away, a `watch_moved` signal
/// fires + warn logs; inbound traffic then hits the ordinary discard
/// rule and in-flight asks time out — the app re-allocates (ids are
/// cheap; ergonomics sugar is Q6).
pub struct EphemeralTarget {
    /// The allocated id, valid as a `from` party while held.
    pub id: TargetId,
    registry: Arc<Registry>,
    // Move-out signal per Q6's eventual ergonomics; kept internal.
    _moved: watch::Receiver<()>,
}

// Manual impl: the registry handle is not `Debug`.
impl std::fmt::Debug for EphemeralTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EphemeralTarget")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Drop for EphemeralTarget {
    fn drop(&mut self) {
        // RAII unregister (§ 3.1). Deliberately infallible — a Drop must
        // never panic; the std mutex is never poisoned (no lock crossing
        // an await anywhere on it).
        self.registry.unregister_ephemeral(&self.id);
    }
}

/// The § 10 exclusive-lease gate: the lease table plus the node's live
/// view. The view is consulted at activation because a delivery whose
/// pre-flight ran under a stale view must never re-acquire a lease the
/// move-out scan has just released — see the placement re-check in
/// [`Registry::dispatch`] and the scan in [`Registry::move_out_leased`].
pub(crate) struct LeaseGate {
    pub(crate) store: Arc<dyn LeaseStore>,
    pub(crate) view: Arc<RwLock<ClusterView>>,
}

/// The node's live-target registry + ephemeral registry (DESIGN § 9.1).
pub(crate) struct Registry {
    me: NodeIdentity,
    factory: Arc<dyn Factory>,
    config: Config,
    /// `target` → live mailbox. Held across `factory.activate` (the
    /// coarse single-flight: one activation in flight per node —
    /// `max_concurrent_activations` bounds the width via permits).
    live: Mutex<HashMap<TargetId, Mailbox>>,
    /// Concurrent-activation permits (§ 12: max_concurrent_activations).
    activation_permits: tokio::sync::Semaphore,
    /// Ids allocated as ephemeral on this node (§ 3.1), bounded by
    /// `ephemeral_registry_capacity`. Std mutex: unregistered from
    /// `EphemeralTarget::drop` (sync context), never held across an await.
    ephemeral: StdMutex<HashMap<TargetId, watch::Sender<()>>>,
    /// `Some` iff `Ownership::Exclusive` is configured: the node then
    /// gates activation on the lease (§ 10), renews the held set, and
    /// halts + releases on loss or move-out. `None` (`View`, the
    /// default) never touches the lease table.
    gate: Option<LeaseGate>,
    /// `shutdown()` has run: refuse dispatch with `NotAccepted` (§ 11).
    stopping: AtomicBool,
}

impl Registry {
    /// Registry serving `me`'s targets through `factory` under `config`.
    /// `gate = Some(..)` wires the § 10 exclusive-lease gate; `None`
    /// runs the `View` policy (placement decides acceptance, the lease
    /// table stays untouched).
    pub(crate) fn new(
        factory: Arc<dyn Factory>,
        me: NodeIdentity,
        config: Config,
        gate: Option<LeaseGate>,
    ) -> Arc<Self> {
        Arc::new(Self {
            me,
            factory,
            config,
            live: Mutex::new(HashMap::new()),
            activation_permits: tokio::sync::Semaphore::new(config.max_concurrent_activations),
            ephemeral: StdMutex::new(HashMap::new()),
            gate,
            stopping: AtomicBool::new(false),
        })
    }

    /// Receive-path routing (§ 7): live target → enqueue; not live →
    /// single-flight activation under the timeout, then enqueue. The
    /// return value is what the transport turns into `Ack` / `Nack`:
    /// `Ok(())` for a Tell accepted after activation (Ack only after
    /// activation, R-PLC-12), an ask resolves `respond` instead.
    ///
    /// Caps (max live targets, concurrent activations, mailbox full) →
    /// `Error::Busy`; refusal/timeout/shutdown → `Error::NotAccepted`.
    /// Under `Ownership::Exclusive` the lease gate runs before
    /// activation; not-held → `Nack(NotAccepted)` (§ 10, Stage 4).
    pub(crate) async fn dispatch(
        self: &Arc<Self>,
        target: TargetId,
        mut envelope: Envelope,
    ) -> Result<()> {
        if self.stopping.load(Ordering::Relaxed) {
            return Err(Error::NotAccepted);
        }
        let mut live = self.live.lock().await;
        let mailbox = match live.get(&target) {
            Some(mailbox) => mailbox,
            None => {
                if self.config.max_live_targets != 0 && live.len() >= self.config.max_live_targets {
                    return Err(Error::Busy);
                }
                // Activation width cap; exhaustion is retryable (§ 12).
                let Ok(_permit) = self.activation_permits.try_acquire() else {
                    return Err(Error::Busy);
                };
                // Pre-activation lease gate (§ 10, `Exclusive`): a
                // domain mailbox exists only while this incarnation holds
                // the lease. Ephemeral ids skip it (R-PLC-10). Runs
                // under the `live` lock — the same lock the move-out
                // scan holds across its halt + release — so the
                // placement re-check below reads a view no older than
                // the scan's: a stale-view pre-flight can never
                // re-acquire a lease the scan just released (the scan
                // either halts this mailbox afterwards or the re-check
                // already saw the swapped view). Refusal (live foreign
                // holder, or placement moved away) is terminal
                // `NotAccepted`; a store failure is retryable `Busy`.
                let granted = match &self.gate {
                    Some(_) if self.is_ephemeral(&target) => None,
                    Some(gate) => {
                        let placed_here = gate
                            .view
                            .read()
                            .await
                            .owner(&target)
                            .is_some_and(|owner| owner.node_id == self.me.node_id());
                        if !placed_here {
                            tracing::debug!(
                                target = ?target,
                                "target moved off this node mid-flight; refusing activation"
                            );
                            return Err(Error::NotAccepted);
                        }
                        Some(self.acquire_lease(&target).await?)
                    }
                    None => None,
                };
                // Single-flight: the `live` lock stays held across
                // `activate`, so concurrent first-messages for ANY target
                // serialize behind activations — coarse but correct
                // (per-target flight costs a second map; recorded as a
                // refinement point in examples/benchmark DESIGN).
                let handler = match tokio::time::timeout(
                    self.config.activation_timeout,
                    self.factory.activate(target.clone()),
                )
                .await
                {
                    Ok(Some(handler)) => handler,
                    // Refusal and timeout are both terminal for this
                    // delivery (R-PLC-12): the app said no, or was too
                    // slow — not a placement problem.
                    Ok(None) | Err(_) => {
                        tracing::debug!(target = ?target, "activation refused or timed out");
                        return Err(Error::NotAccepted);
                    }
                };
                let (tx, rx) = mpsc::channel(self.config.mailbox_capacity);
                let handle = spawn_mailbox(Arc::clone(self), target.clone(), handler, rx);
                live.insert(
                    target.clone(),
                    Mailbox {
                        tx,
                        handle,
                        epoch: granted,
                    },
                );
                live.get(&target).expect("entry just inserted")
            }
        };
        let epoch = mailbox.epoch;
        let tx = mailbox.tx.clone();
        // `live` released before the send: mailbox delivery must not
        // serialize behind activation of other targets.
        drop(live);
        // The owner stamps the granted epoch onto every delivery (§ 10):
        // `MsgCtx.epoch` is the app's fencing token, authoritative here.
        envelope.ctx.epoch = epoch;
        match tx.try_send(envelope) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => Err(Error::Busy),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                // The mailbox task died (panic halt-unload raced this
                // enqueue): drop the stale entry; the sender's retry
                // re-activates (R-MSG-11 restart-on-next-message).
                self.live.lock().await.remove(&target);
                Err(Error::Busy)
            }
        }
    }

    /// The § 10 pre-activation gate: acquire-or-renew the lease with one
    /// conditional write. `Ok(epoch)` = held; a live foreign incarnation
    /// is terminal `NotAccepted` (the requester's view refresh points it
    /// at the holder); store failure — or a store that hangs inside the
    /// activation budget — is retryable `Busy`, so a flaky coordination
    /// backend never freezes the shared `live` lock indefinitely.
    async fn acquire_lease(&self, target: &TargetId) -> Result<Epoch> {
        let gate = self
            .gate
            .as_ref()
            .expect("the gate runs only with a lease store");
        match tokio::time::timeout(
            self.config.activation_timeout,
            gate.store
                .try_acquire(target, &self.me, self.config.lease_ttl),
        )
        .await
        {
            Ok(Ok(Some(epoch))) => Ok(epoch),
            Ok(Ok(None)) => {
                tracing::debug!(
                    target = ?target,
                    "lease held by a live foreign incarnation; refusing activation"
                );
                Err(Error::NotAccepted)
            }
            Ok(Err(err)) => {
                tracing::warn!(%err, target = ?target, "lease acquire failed");
                Err(Error::Busy)
            }
            Err(_) => {
                tracing::warn!(target = ?target, "lease acquire timed out");
                Err(Error::Busy)
            }
        }
    }

    /// The targets held under the lease gate: live mailboxes with a
    /// granted epoch — the renewal batch (§ 10).
    pub(crate) async fn held_targets(&self) -> Vec<TargetId> {
        self.live
            .lock()
            .await
            .iter()
            .filter(|(_, mailbox)| mailbox.epoch.is_some())
            .map(|(target, _)| target.clone())
            .collect()
    }

    /// One round of the exclusive-lease renewal schedule (§ 10, driven
    /// by the poll-loop interval): batch-renew every held target; rows
    /// the store no longer matches are **lost** — warn + halt (release
    /// rides `halt`; a later re-acquisition bumps the epoch). A store
    /// failure keeps the mailboxes: the next round retries, and real
    /// expiries surface as losses.
    pub(crate) async fn renew_held(&self) {
        let Some(gate) = &self.gate else {
            return;
        };
        let held = self.held_targets().await;
        if held.is_empty() {
            return;
        }
        match gate
            .store
            .renew(&self.me, &held, self.config.lease_ttl)
            .await
        {
            Ok(alive) => {
                let alive: HashSet<TargetId> = alive.into_iter().collect();
                let lost: Vec<&TargetId> = held.iter().filter(|t| !alive.contains(t)).collect();
                if !lost.is_empty() {
                    tracing::warn!(
                        count = lost.len(),
                        targets = ?lost,
                        "lease renewal lost targets; halting and releasing"
                    );
                    for target in lost {
                        self.halt(target).await;
                    }
                }
            }
            Err(err) => {
                tracing::warn!(
                    %err,
                    held = held.len(),
                    "lease renewal failed; keeping mailboxes, next round retries"
                );
            }
        }
    }

    /// Allocate a target id that hashes here under `view` (§ 3.1):
    /// random-start counter nonce over
    /// `node_name ‖ 0x00 ‖ boot_id ‖ nonce_be32`, first winner of
    /// `view.owner(candidate) == self` within the probe cap. Pure
    /// placement — no store write, no peer message.
    pub(crate) async fn allocate(
        self: &Arc<Self>,
        view: &ClusterView,
        me: &NodeIdentity,
    ) -> Result<EphemeralTarget> {
        // Random start nonce: `RandomState::new` is seeded from system
        // entropy per instance, so concurrent allocators probe disjoint
        // candidate runs (no `rand` dependency in the library).
        use std::hash::{BuildHasher, Hasher};
        let start = std::collections::hash_map::RandomState::new()
            .build_hasher()
            .finish() as u32;
        let mut candidate_bytes = Vec::with_capacity(me.node_id().len() + 1 + 16 + 4);
        candidate_bytes.extend_from_slice(me.node_id().as_bytes());
        candidate_bytes.push(0x00);
        candidate_bytes.extend_from_slice(me.boot_id().as_bytes());
        let base = candidate_bytes.len();
        for probe in 0..self.config.alloc_probe_cap {
            let nonce = start.wrapping_add(probe);
            if base + 4 > candidate_bytes.len() {
                candidate_bytes.resize(base + 4, 0);
            }
            candidate_bytes[base..].copy_from_slice(&nonce.to_be_bytes());
            let candidate = TargetId::new(candidate_bytes.clone());
            if view
                .owner(&candidate)
                .is_some_and(|owner| owner.node_id == me.node_id())
            {
                let (tx, moved_rx) = watch::channel(());
                let mut ephemeral = self.ephemeral.lock().expect("ephemeral lock");
                if ephemeral.len() >= self.config.ephemeral_registry_capacity {
                    return Err(Error::Busy); // registry full; caller may drop handles
                }
                ephemeral.insert(candidate.clone(), tx);
                return Ok(EphemeralTarget {
                    id: candidate,
                    registry: Arc::clone(self),
                    _moved: moved_rx,
                });
            }
        }
        Err(Error::AllocExhausted)
    }

    /// RAII unregister for [`EphemeralTarget::drop`].
    pub(crate) fn unregister_ephemeral(&self, id: &TargetId) {
        let _removed = self.ephemeral.lock().expect("ephemeral lock").remove(id);
    }

    /// Whether `id` is an ephemeral id allocated on this node (the
    /// `from`-hosting pre-flight, R-ID-4).
    pub(crate) fn is_ephemeral(&self, id: &TargetId) -> bool {
        self.ephemeral
            .lock()
            .expect("ephemeral lock")
            .contains_key(id)
    }

    /// Apply a new view (§ 11 / rnkr `apply_view`): scan the ephemeral
    /// registry — ids the new view no longer places here fire their
    /// `watch_moved` signal + warn log and are unregistered (§ 3.1).
    /// The leased move-out pass is separate ([`Self::move_out_leased`]),
    /// run by the node **after** the view swap so the gate's placement
    /// re-check sees the same view the scan halted against.
    pub(crate) async fn apply_view(&self, new_view: &ClusterView) {
        let moved: Vec<TargetId> = {
            let ephemeral = self.ephemeral.lock().expect("ephemeral lock");
            ephemeral
                .keys()
                .filter(|id| {
                    !new_view
                        .owner(id)
                        .is_some_and(|owner| owner.node_id == self.me.node_id())
                })
                .cloned()
                .collect()
        };
        if moved.is_empty() {
            return;
        }
        let mut ephemeral = self.ephemeral.lock().expect("ephemeral lock");
        for id in &moved {
            if let Some(tx) = ephemeral.remove(id) {
                tracing::warn!(
                    target = ?id,
                    "ephemeral id moved off this node under the new view; unregistered"
                );
                // Receiver-only signal; failure = nobody listens (Q6).
                let _ = tx.send(());
            }
        }
    }

    /// The § 10 leased move-out pass (`Exclusive` only): epoch-granted
    /// mailboxes the current view no longer places here halt + release —
    /// the new owner's acquire must not wait for our TTL. One `live`
    /// guard spans scan + halt, making the pass atomic against the
    /// dispatch gate (which holds the same lock from its placement
    /// re-check through the mailbox insert): an activation either
    /// completes before the scan and is halted by it, or starts after
    /// and re-checks against the already-swapped view. A `View`-mode
    /// registry holds nothing and returns immediately.
    pub(crate) async fn move_out_leased(&self) {
        let Some(gate) = &self.gate else {
            return;
        };
        let mut live = self.live.lock().await;
        let view = gate.view.read().await;
        let moved: Vec<TargetId> = live
            .iter()
            .filter(|(target, mailbox)| {
                mailbox.epoch.is_some()
                    && !view
                        .owner(target)
                        .is_some_and(|owner| owner.node_id == self.me.node_id())
            })
            .map(|(target, _)| target.clone())
            .collect();
        drop(view);
        for target in moved {
            tracing::info!(
                target = ?target,
                "leased target moved off this node under the new view; halting and releasing"
            );
            self.halt_locked(&mut live, &target).await;
        }
    }

    /// Halt + unload one target (panic, lease loss, or move-out under
    /// `Exclusive`, § 9.1/§ 10): stop the task, remove the entry; the
    /// next message re-activates. A mailbox that had been granted a
    /// lease releases it here — the single release site for all three
    /// paths. The store's `(node_id, boot_id)` holder guard makes the
    /// release of an already-stolen row a provable no-op, and a release
    /// of our own row expires it while the epoch lineage stays
    /// monotonic (§ 10).
    pub(crate) async fn halt(&self, target: &TargetId) {
        let mut live = self.live.lock().await;
        self.halt_locked(&mut live, target).await;
    }

    /// [`Self::halt`] under an already-held `live` guard (the move-out
    /// scan halts its whole batch under one guard so no dispatch can
    /// slip an activation between the scan and a release). The release
    /// runs under the guard, bounded by the activation budget so a hung
    /// store never freezes the registry — the row then just expires on
    /// the store clock.
    async fn halt_locked(&self, live: &mut HashMap<TargetId, Mailbox>, target: &TargetId) {
        if let Some(mailbox) = live.remove(target) {
            // Dropping the mailbox drops the sender; the handler task
            // ends after its current message.
            tracing::debug!(target = ?target, "target halted and unloaded");
            // Only a gated mailbox (`epoch` granted) ever wrote the
            // lease table — ephemeral and `View` mailboxes skip the call.
            let Some(gate) = &self.gate else { return };
            if mailbox.epoch.is_none() {
                return;
            }
            match tokio::time::timeout(
                self.config.activation_timeout,
                gate.store.release(target, &self.me),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    tracing::warn!(
                        %err,
                        target = ?target,
                        "lease release on halt failed; the row expires on the store clock"
                    );
                }
                Err(_) => {
                    tracing::warn!(
                        target = ?target,
                        "lease release on halt timed out; the row expires on the store clock"
                    );
                }
            }
        }
    }

    /// Graceful shutdown (§ 11): stop accepting, drop every live target.
    pub(crate) async fn shutdown(&self) {
        self.stopping.store(true, Ordering::Relaxed);
        let drained: Vec<(TargetId, Mailbox)> = {
            let mut live = self.live.lock().await;
            live.drain().collect()
        };
        // Queues drop unwritten: in-flight inbound messages were NACKed
        // or die with the node (§ 11 drain-or-NACK; the spike takes the
        // NACK side — no drain).
        tracing::debug!(count = drained.len(), "registry shut down");
    }
}

/// The diagnostic for a handler panic (§ 9.1 halt-unload): tell's entry
/// is discarded with it, ask resolves an error answer.
const PANIC_DIAG: &[u8] = b"target panicked";

/// The single-writer task of one live target (R-MSG-11): drain the
/// mailbox in order, one handler call at a time. Handler **panics** are
/// isolated via an inner spawn: the exchange resolves an error
/// diagnostic, the entry is halted and the task ends — the next message
/// re-activates (§ 9.1 halt-unload).
fn spawn_mailbox(
    registry: Arc<Registry>,
    target: TargetId,
    handler: Arc<dyn Target>,
    mut inbox: mpsc::Receiver<Envelope>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(envelope) = inbox.recv().await {
            let Envelope {
                ctx,
                payload,
                respond,
            } = envelope;
            let running = {
                let handler = Arc::clone(&handler);
                match respond {
                    None => {
                        let done = tokio::spawn(async move { handler.tell(ctx, payload).await });
                        done.await.err().map(|_| PANIC_DIAG.to_vec())
                    }
                    Some(tx) => {
                        let outcome =
                            tokio::spawn(async move { handler.ask(ctx, payload).await }).await;
                        match outcome {
                            Ok(result) => {
                                // Resolved to the transport's answer
                                // task; a dropped oneshot = requester gone.
                                let _ = tx.send(result);
                                None
                            }
                            Err(_) => Some(PANIC_DIAG.to_vec()),
                        }
                    }
                }
            };
            if running.is_some() {
                tracing::warn!(target = ?target, "target handler panicked; halting");
                registry.halt(&target).await;
                return;
            }
        }
    })
}

// ---------------------------------------------------------------------------
// exclusive-lease gate (DESIGN § 10) — in-crate unit tests on the paused
// tokio clock: the store pair is the shared in-process `MemoryStore`, the
// registry is driven directly (no node, no poll loop — `renew_held` is the
// exact body the poll-loop arm runs).
// ---------------------------------------------------------------------------

#[cfg(all(test, feature = "test-util"))]
mod exclusive_tests {
    use std::time::Duration;

    use super::*;
    use crate::{MemoryStore, core::Ownership, topology::Member};

    /// Replies `payload + epoch-text` (`"none"` when no epoch was
    /// stamped): the test sees exactly what `MsgCtx` carried.
    struct EpochTarget;

    #[async_trait]
    impl Target for EpochTarget {
        async fn tell(self: Arc<Self>, _ctx: MsgCtx, _payload: Vec<u8>) {}

        async fn ask(
            self: Arc<Self>,
            ctx: MsgCtx,
            mut payload: Vec<u8>,
        ) -> std::result::Result<Vec<u8>, Vec<u8>> {
            let epoch = ctx
                .epoch
                .map(|epoch| epoch.to_string())
                .unwrap_or_else(|| "none".to_owned());
            payload.extend_from_slice(epoch.as_bytes());
            Ok(payload)
        }
    }

    #[derive(Default)]
    struct CountingFactory {
        activations: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl Factory for CountingFactory {
        async fn activate(&self, _target: TargetId) -> Option<Arc<dyn Target>> {
            self.activations.fetch_add(1, Ordering::Relaxed);
            Some(Arc::new(EpochTarget))
        }
    }

    /// Lease store whose every call fails — the § 10 store-error premise.
    struct Poisoned;

    #[async_trait]
    impl LeaseStore for Poisoned {
        async fn try_acquire(
            &self,
            _target: &TargetId,
            _me: &NodeIdentity,
            _ttl: Duration,
        ) -> crate::Result<Option<Epoch>> {
            Err(crate::Error::Store("poisoned".into()))
        }

        async fn renew(
            &self,
            _me: &NodeIdentity,
            _targets: &[TargetId],
            _ttl: Duration,
        ) -> crate::Result<Vec<TargetId>> {
            Err(crate::Error::Store("poisoned".into()))
        }

        async fn release(&self, _target: &TargetId, _me: &NodeIdentity) -> crate::Result<()> {
            Err(crate::Error::Store("poisoned".into()))
        }

        async fn release_all(&self, _me: &NodeIdentity) -> crate::Result<()> {
            Err(crate::Error::Store("poisoned".into()))
        }
    }

    fn config(ownership: Ownership) -> Config {
        Config {
            ownership,
            lease_ttl: Duration::from_millis(600),
            lease_renew: Duration::from_millis(150),
            poll_interval: Duration::from_millis(100),
            membership_ttl: Duration::from_millis(400),
            activation_timeout: Duration::from_secs(1),
            ..Config::default()
        }
    }

    /// A live view over `names` seeded into the registry's gate (the
    /// gate's placement re-check consults it; `owner` hashes only
    /// names, so the addresses are irrelevant).
    fn seeded_view(names: &[&str]) -> Arc<RwLock<ClusterView>> {
        let members = names
            .iter()
            .map(|name| Member::of(&NodeIdentity::new(*name), "127.0.0.1:1"))
            .collect();
        Arc::new(RwLock::new(ClusterView::new(members)))
    }

    /// Registry over `store` (gate on with `ownership`); returns it with
    /// its factory (the activation counter) and the gate's live view.
    fn registry(
        store: Option<Arc<dyn LeaseStore>>,
        name: &str,
        ownership: Ownership,
    ) -> (
        Arc<Registry>,
        Arc<CountingFactory>,
        Arc<RwLock<ClusterView>>,
    ) {
        let me = NodeIdentity::new(name);
        let view = seeded_view(std::slice::from_ref(&name));
        let factory = Arc::new(CountingFactory::default());
        let gate = store.map(|store| LeaseGate {
            store,
            view: Arc::clone(&view),
        });
        (
            Registry::new(
                Arc::clone(&factory) as Arc<dyn Factory>,
                me,
                config(ownership),
                gate,
            ),
            factory,
            view,
        )
    }

    fn exclusive(
        store: &Arc<MemoryStore>,
        name: &str,
    ) -> (
        Arc<Registry>,
        Arc<CountingFactory>,
        Arc<RwLock<ClusterView>>,
    ) {
        let (registry, factory, view) = registry(
            Some(Arc::clone(store) as Arc<dyn LeaseStore>),
            name,
            Ownership::Exclusive,
        );
        (registry, factory, view)
    }

    fn target(name: &str) -> TargetId {
        TargetId::new(name.as_bytes().to_vec())
    }

    /// One ask through `dispatch`, resolved to the handler's answer.
    async fn ask(
        registry: &Arc<Registry>,
        target: &TargetId,
    ) -> crate::Result<std::result::Result<Vec<u8>, Vec<u8>>> {
        let (tx, rx) = oneshot::channel();
        registry
            .dispatch(
                target.clone(),
                Envelope {
                    ctx: MsgCtx {
                        from: None,
                        msg_id: 1,
                        epoch: None,
                    },
                    payload: Vec::new(),
                    respond: Some(tx),
                },
            )
            .await?;
        Ok(rx.await.expect("answer resolves"))
    }

    fn activations(factory: &Arc<CountingFactory>) -> usize {
        factory.activations.load(Ordering::Relaxed)
    }

    /// The § 10 gate end-to-end: first message acquires and stamps epoch
    /// 1; the holder's later messages reuse the mailbox (no re-acquire,
    /// no re-activate); a foreign live incarnation is refused without
    /// activating; after TTL expiry the newcomer takes over at the
    /// bumped epoch; `View` mode leaves both the epoch and the table
    /// untouched.
    #[tokio::test(start_paused = true)]
    async fn gate_grants_stamps_and_refuses_foreign_holders() {
        let table = Arc::new(MemoryStore::new());
        let (a, fa, _va) = exclusive(&table, "a");
        let t = target("x");

        assert_eq!(
            ask(&a, &t).await.unwrap().unwrap(),
            b"1",
            "first grant is epoch 1"
        );
        assert_eq!(a.held_targets().await, vec![t.clone()]);
        assert_eq!(ask(&a, &t).await.unwrap().unwrap(), b"1");
        assert_eq!(
            activations(&fa),
            1,
            "the mailbox stays live, no re-activation"
        );

        // Same tables, foreign incarnation: the live row bars activation.
        let (b, fb, _vb) = exclusive(&table, "b");
        assert!(matches!(ask(&b, &t).await, Err(Error::NotAccepted)));
        assert_eq!(
            activations(&fb),
            0,
            "a refused gate never reaches the factory"
        );

        // Expiry (no renewals run here): the row is stealable, epoch bumps.
        tokio::time::advance(Duration::from_millis(700)).await;
        assert_eq!(
            ask(&b, &t).await.unwrap().unwrap(),
            b"2",
            "the takeover bumps the epoch"
        );
    }

    /// A store failure behind the gate is retryable `Busy` (never a
    /// silent drop, never a terminal refusal) and never activates.
    #[tokio::test(start_paused = true)]
    async fn store_failure_maps_to_retryable_busy() {
        let (registry, factory, _view) =
            registry(Some(Arc::new(Poisoned)), "a", Ownership::Exclusive);
        assert!(matches!(
            ask(&registry, &target("x")).await,
            Err(Error::Busy)
        ));
        assert_eq!(activations(&factory), 0);
    }

    /// Move-out under a growing view: the leased mailbox the swapped
    /// view no longer places here is halted **and its lease released
    /// without waiting for the TTL** — a fresh holder acquires on the
    /// spot, at the bumped epoch (release keeps the row and its
    /// lineage). The gate's placement re-check then bars a stale-view
    /// delivery from re-acquiring the released row.
    #[tokio::test(start_paused = true)]
    async fn move_out_halts_and_releases_before_the_ttl() {
        let table = Arc::new(MemoryStore::new());
        let (a, fa, va) = exclusive(&table, "a");
        // The {a, b} view and an HRW target it places on b (scores use
        // the member names only, so the addresses are irrelevant).
        let me_b = NodeIdentity::new("b");
        let grown = ClusterView::new(vec![
            Member::of(&a.me, "127.0.0.1:1"),
            Member::of(&me_b, "127.0.0.1:2"),
        ]);
        let t = (0..)
            .map(|i| target(&format!("move-{i}")))
            .find(|id| grown.owner(id).is_some_and(|m| m.node_id == "b"))
            .expect("an HRW target placed on b");

        assert_eq!(ask(&a, &t).await.unwrap().unwrap(), b"1");
        // The node order: swap the view, then the leased pass.
        *va.write().await = grown;
        a.move_out_leased().await;

        assert!(a.held_targets().await.is_empty(), "the mailbox is gone");
        assert_eq!(activations(&fa), 1, "move-out never activates");
        // The re-check closes the race: a delivery that pre-flighted
        // under the old view is refused, never re-acquires the row.
        assert!(matches!(ask(&a, &t).await, Err(Error::NotAccepted)));
        assert_eq!(
            activations(&fa),
            1,
            "the re-check refuses before the factory"
        );
        // No clock advance: only a release can hand the row over while
        // the 600 ms TTL has not elapsed.
        let probe = table.with_address("probe");
        let epoch = probe
            .try_acquire(&t, &NodeIdentity::new("probe"), Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(epoch, Some(2), "the takeover bumps the kept epoch");
    }

    /// Renewal round: inside the TTL the batch renews and mailboxes stay;
    /// once a row is expired and stolen the round reports the loss and
    /// halts (release of the stolen row is a holder-guarded no-op); the
    /// next grant after another expiry carries the bumped epoch.
    #[tokio::test(start_paused = true)]
    async fn renew_loss_halts_and_the_next_grant_bumps() {
        let table = Arc::new(MemoryStore::new());
        let (a, _fa, _va) = exclusive(&table, "a");
        let t = target("x");
        assert_eq!(ask(&a, &t).await.unwrap().unwrap(), b"1");

        // Renewal inside the TTL keeps the mailbox.
        tokio::time::advance(Duration::from_millis(300)).await;
        a.renew_held().await;
        assert_eq!(a.held_targets().await, vec![t.clone()]);

        // Expiry + theft: the next round loses the row and halts.
        tokio::time::advance(Duration::from_millis(700)).await;
        let thief = NodeIdentity::new("thief");
        let stolen = table
            .with_address("thief")
            .try_acquire(&t, &thief, Duration::from_millis(600))
            .await
            .unwrap();
        assert_eq!(stolen, Some(2));
        a.renew_held().await;
        assert!(a.held_targets().await.is_empty(), "the lost target halted");

        // The thief holds it live — re-activation is refused; after the
        // thief's own expiry the grant bumps to 3.
        assert!(matches!(ask(&a, &t).await, Err(Error::NotAccepted)));
        tokio::time::advance(Duration::from_millis(700)).await;
        assert_eq!(ask(&a, &t).await.unwrap().unwrap(), b"3");
    }

    /// R-PLC-10 under `Exclusive`: an ephemeral id allocated on this node
    /// skips the gate — activation answers with no epoch, nothing enters
    /// the held set, and the lease table never sees the id.
    #[tokio::test(start_paused = true)]
    async fn ephemeral_ids_skip_the_gate() {
        let table = Arc::new(MemoryStore::new());
        let (a, _fa, _va) = exclusive(&table, "a");
        let view = ClusterView::new(vec![Member::of(&a.me, "127.0.0.1:1")]);
        let ephemeral = a.allocate(&view, &a.me).await.unwrap();

        assert_eq!(ask(&a, &ephemeral.id).await.unwrap().unwrap(), b"none");
        assert!(a.held_targets().await.is_empty());
        let probe = table.with_address("probe");
        let rows = probe
            .renew(
                &NodeIdentity::new("probe"),
                std::slice::from_ref(&ephemeral.id),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert!(
            rows.is_empty(),
            "the lease table never saw the ephemeral id"
        );
    }
}
