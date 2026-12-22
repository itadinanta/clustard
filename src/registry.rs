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

#![allow(dead_code)] // scaffold: registry and mailbox internals gain users with the Stage 2 bodies.

use std::{collections::HashMap, sync::Arc};

use async_trait::async_trait;
use tokio::sync::{Mutex, mpsc, oneshot, watch};

use crate::{error::Result, store::Epoch, target::TargetId, view::ClusterView};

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
    handle: tokio::task::JoinHandle<()>,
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
        // Stage 2: `registry.unregister_ephemeral(&self.id)`. Deliberately
        // not `todo!()` — a Drop must never panic.
    }
}

/// The node's live-target registry + ephemeral registry (DESIGN § 9.1).
pub(crate) struct Registry {
    factory: Arc<dyn Factory>,
    /// `target` → live mailbox.
    live: Mutex<HashMap<TargetId, Mailbox>>,
    /// Concurrent-activation permit state (§ 12: max_concurrent_activations).
    _activation_permits: tokio::sync::Semaphore,
    /// Ids allocated as ephemeral on this node (§ 3.1), bounded by
    /// `ephemeral_registry_capacity`.
    ephemeral: Mutex<HashMap<TargetId, watch::Sender<()>>>,
}

impl Registry {
    /// Registry serving targets through `factory`.
    pub(crate) fn new(factory: Arc<dyn Factory>) -> Arc<Self> {
        let _ = factory;
        todo!()
    }

    /// Receive-path routing (§ 7): live target → enqueue; not live →
    /// single-flight activation under the timeout, then enqueue. The
    /// return value is what the transport turns into `Ack` / `Nack`:
    /// `Ok(true)` for a Tell accepted after activation (Ack only after
    /// activation, R-PLC-12), an ask resolves `respond` instead.
    ///
    /// Caps (max live targets, concurrent activations, pending slot
    /// full) → `Error::Busy`; refusal/timeout → `Error::NotAccepted`.
    /// Under `Ownership::Exclusive` the lease gate runs before
    /// activation; not-held → `Nack(NotAccepted)` (§ 10).
    pub(crate) async fn dispatch(&self, target: TargetId, envelope: Envelope) -> Result<()> {
        let _ = (target, envelope);
        todo!()
    }

    /// Allocate a target id that hashes here under `view` (§ 3.1):
    /// random-start counter nonce over
    /// `node_name ‖ 0x00 ‖ boot_id ‖ nonce_be32`, first winner of
    /// `view.owner(candidate) == self` within the probe cap. Pure
    /// placement — no store write, no peer message.
    pub(crate) async fn allocate(
        &self,
        view: &ClusterView,
        me: &crate::identity::NodeIdentity,
    ) -> Result<EphemeralTarget> {
        let _ = (view, me);
        todo!()
    }

    /// RAII unregister for [`EphemeralTarget::drop`].
    pub(crate) fn unregister_ephemeral(&self, id: &TargetId) {
        let _ = id;
        todo!()
    }

    /// Apply a new view (§ 11 / rnkr `apply_view`): scan the ephemeral
    /// registry — ids the new view no longer places here fire their
    /// `watch_moved` signal + warn log (§ 3.1); under `Exclusive`,
    /// release and unload targets that moved away.
    pub(crate) async fn apply_view(&self, new_view: &ClusterView) {
        let _ = new_view;
        todo!()
    }

    /// Halt + unload one target (panic, or lease loss under `Exclusive`,
    /// § 9.1/§ 10): stop the task, remove the entry; the next message
    /// re-activates.
    pub(crate) async fn halt(&self, target: &TargetId) {
        let _ = target;
        todo!()
    }

    /// Graceful shutdown (§ 11): stop accepting, drain or NACK inbound
    /// queues, drop every live target.
    pub(crate) async fn shutdown(&self) {
        todo!()
    }
}
