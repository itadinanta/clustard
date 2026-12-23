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
    collections::HashMap,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    },
};

use async_trait::async_trait;
use tokio::{
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
};

use crate::{
    Config,
    core::{Error, NodeIdentity, Result, TargetId},
    mapping::{ClusterView, Epoch},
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

    /// Request/response. The `Err` payload is diagnostic bytes carried
    /// in `Response(status=Error)`. A panic is isolated: the task stops,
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
    /// The exchange id (echoed by the response).
    pub msg_id: u64,
    /// The held lease epoch while `Ownership::Exclusive` grants one
    /// (§ 10) — the app's fencing stamp; `None` otherwise.
    pub epoch: Option<Epoch>,
}

/// One message in flight to a mailbox: ask carries the oneshot the
/// dispatch resolves into the `Response` frame; tell does not.
pub(crate) struct Envelope {
    pub(crate) ctx: MsgCtx,
    pub(crate) payload: Vec<u8>,
    pub(crate) respond: Option<oneshot::Sender<std::result::Result<Vec<u8>, Vec<u8>>>>,
}

/// A live target: its bounded mailbox plus the single handler task.
pub(crate) struct Mailbox {
    tx: mpsc::Sender<Envelope>,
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
    /// `shutdown()` has run: refuse dispatch with `NotAccepted` (§ 11).
    stopping: AtomicBool,
}

impl Registry {
    /// Registry serving `me`'s targets through `factory` under `config`.
    pub(crate) fn new(factory: Arc<dyn Factory>, me: NodeIdentity, config: Config) -> Arc<Self> {
        Arc::new(Self {
            me,
            factory,
            config,
            live: Mutex::new(HashMap::new()),
            activation_permits: tokio::sync::Semaphore::new(config.max_concurrent_activations),
            ephemeral: StdMutex::new(HashMap::new()),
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
        envelope: Envelope,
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
                live.insert(target.clone(), Mailbox { tx, handle });
                live.get(&target).expect("entry just inserted")
            }
        };
        let tx = mailbox.tx.clone();
        // `live` released before the send: mailbox delivery must not
        // serialize behind activation of other targets.
        drop(live);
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
    /// `watch_moved` signal + warn log and are unregistered (§ 3.1);
    /// under `Exclusive`, release and unload targets that moved away
    /// (Stage 4).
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

    /// Halt + unload one target (panic, or lease loss under `Exclusive`,
    /// § 9.1/§ 10): stop the task, remove the entry; the next message
    /// re-activates.
    pub(crate) async fn halt(&self, target: &TargetId) {
        if self.live.lock().await.remove(target).is_some() {
            // Dropping the mailbox drops the sender; the handler task
            // ends after its current message.
            tracing::debug!(target = ?target, "target halted and unloaded");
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
/// is discarded with it, ask resolves an error response.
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
                                // Resolved to the transport's response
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
