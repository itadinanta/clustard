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

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::sync::{RwLock, oneshot, watch};

use crate::{
    Config,
    core::{Error, NodeIdentity, Result, TargetId},
    mapping::ClusterView,
    routing::{Envelope, MsgCtx, Registry},
    serialization::{AnswerStatus, Frame, NackReason},
    topology::Member,
    transport::{DROPPED_REQUEST_DIAG, PeerConn, PeerPool},
};

/// Ask/tell handle handed out by a running node (R-ID-3).
pub struct Client {
    /// This node's identity (capability basis).
    me: NodeIdentity,
    /// Shared with the node's poll loop; reads here, swaps on hash change.
    view: Arc<RwLock<ClusterView>>,
    /// One persistent connection per live peer (R-TRN-2).
    pool: Arc<PeerPool>,
    /// Receive-path dispatch target (activation + mailbox) and the
    /// ephemeral registry backing the `from`-hosting check (R-ID-4).
    registry: Arc<Registry>,
    /// Pending exchanges awaiting `Ack`/`Answer`/`Nack`, correlated by
    /// `msg_id` — ids are unique per node incarnation (§ 6), and
    /// `Ack`/`Nack` carry no `from`, so the id alone is the key; the
    /// expected `from` rides in the entry for the answer check
    /// (examples/benchmark DESIGN deviation 3). Std mutex: every critical
    /// section is a map operation, never held across an `await`, so the
    /// sync `on_ack`/`on_nack` conn-task hooks can lock it too.
    pending: StdMutex<HashMap<u64, PendingExchange>>,
    /// Monotonic `msg_id` source, seeded from a boot random (§ 6).
    next_msg_id: AtomicU64,
    config: Config,
    /// Node stop signal: sends fail fast once shutdown began.
    stop: watch::Receiver<bool>,
    /// Hand-off for ask answers to be routed (see
    /// [`route_reply`](Self::route_reply)): the pool-based send runs on
    /// the routing task, not the connection reader that produced the
    /// answer.
    reply_tx: tokio::sync::mpsc::Sender<Frame>,
}

/// What a registered pending exchange waits for: `Ack` (tell) or the
/// routed `Answer` (ask). A mismatching frame for a live exchange is a
/// protocol oddity — ignored, the exchange keeps waiting for its kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expect {
    Ack,
    Answer,
}

/// Resolution delivered to the waiting exchange: terminal, or retryable
/// (`Nack(NotOwner|Busy)`) so the attempt loop refreshes and retries.
enum Exchange {
    Done(Result<Vec<u8>>),
    Retry,
}

/// Outcome of one self-delivery attempt ([`run_local`](Client::run_local)):
/// the exchange completed, or the local registry was saturated — the
/// same retryable state the wire `Nack(Busy)` drives.
enum Local {
    Done(Result<Vec<u8>>),
    Retry,
}

/// One in-flight exchange: the waiter's oneshot (first answer wins,
/// later duplicates discarded, R-MSG-6).
struct PendingExchange {
    /// The `from` id the answer must be addressed to (frame `target`).
    from: TargetId,
    expect: Expect,
    tx: oneshot::Sender<Exchange>,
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
    /// Client for `me` over `pool`/`registry`/`view` (called once by
    /// `ClusterNode::start`).
    pub(crate) fn new(
        me: NodeIdentity,
        view: Arc<RwLock<ClusterView>>,
        pool: Arc<PeerPool>,
        registry: Arc<Registry>,
        config: Config,
        stop: watch::Receiver<bool>,
    ) -> Arc<Self> {
        use std::hash::{BuildHasher, Hasher};
        // msg_id seed: distinct per incarnation, so ids from two boots of
        // the same name never collide in a peer's correlation (§ 6).
        let seed = std::collections::hash_map::RandomState::new()
            .build_hasher()
            .finish();
        // Answer hand-off queue (see the routing task below).
        let (reply_tx, mut reply_rx) =
            tokio::sync::mpsc::channel::<Frame>(config.peer_queue_frames);
        let client = Arc::new(Self {
            me,
            view,
            pool,
            registry,
            pending: StdMutex::new(HashMap::new()),
            next_msg_id: AtomicU64::new(seed | 1),
            config,
            stop,
            reply_tx,
        });
        // The answer-routing task: answers produced on inbound
        // connections hand their frame to this queue instead of dialing
        // through the pool inline. Beyond keeping the reader task free
        // of connection establishment, the queue boundary is what breaks
        // the type cycle the inline call would form
        // (`handle_frame → pool → dial → reader → handle_frame`).
        let weak = Arc::downgrade(&client);
        tokio::spawn(async move {
            while let Some(frame) = reply_rx.recv().await {
                let Some(client) = weak.upgrade() else {
                    break; // client gone; queued replies die with it
                };
                if let Err(err) = client.route_reply_frame(frame).await {
                    tracing::warn!(%err, "ask answer could not be routed");
                }
            }
        });
        client
    }

    /// Deliver `from`, `target`, `payload`: placement → peer connection
    /// → `Ack` awaited (§ 7 send). Success = the receiving application
    /// took responsibility (R-MSG-4).
    pub async fn tell(&self, from: &TargetId, target: TargetId, payload: Vec<u8>) -> Result<()> {
        let msg_id = self.next_id();
        let frame = Frame::Tell {
            msg_id,
            from: from.clone(),
            target: target.clone(),
            payload,
        };
        self.run_exchange(&frame, &target, from, Expect::Ack, self.config.ask_timeout)
            .await
            .map(|_| ())
    }

    /// Like [`tell`](Self::tell), then await the `Answer` routed back
    /// to `from` (the reply destination **is** `from`, R-MSG-3);
    /// duplicates beyond the first are discarded (R-MSG-6).
    pub async fn ask(
        &self,
        from: &TargetId,
        target: TargetId,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>> {
        self.ask_impl(from, target, payload, self.config.ask_timeout)
            .await
    }

    async fn ask_impl(
        &self,
        from: &TargetId,
        target: TargetId,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        let msg_id = self.next_id();
        let frame = Frame::Ask {
            msg_id,
            from: from.clone(),
            target: target.clone(),
            payload,
        };
        self.run_exchange(&frame, &target, from, Expect::Answer, timeout)
            .await
    }

    /// Sugar: allocate an ephemeral id internally, ask, drop the handle
    /// (§ 3.1, RAII).
    pub async fn ask_anon(&self, target: TargetId, payload: Vec<u8>) -> Result<Vec<u8>> {
        let view = self.view.read().await;
        let reply = self.registry.allocate(&view, &self.me).await?;
        drop(view);
        self.ask(&reply.id, target, payload).await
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
            timeout: None,
        }
    }

    /// § 7 send path with the attempt budget: pre-flight (shutdown,
    /// `from` hosting, caps), then per attempt — placement → pooled conn
    /// → register pending **before** sending → await `Ack`/`Answer`
    /// under the remaining budget. Retryable failures (NACK, connect
    /// error) refresh the view and retry; the overall `timeout` never
    /// extends.
    ///
    /// Under `Config::local_bypass` (default) an attempt whose owner is
    /// this node skips the connection entirely ([`run_local`](Self::run_local));
    /// the attempt budget and deadline apply to both carriers.
    async fn run_exchange(
        &self,
        frame: &Frame,
        target: &TargetId,
        from: &TargetId,
        expect: Expect,
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        if *self.stop.borrow() {
            return Err(Error::Shutdown);
        }
        self.check_hosted(from).await?;
        crate::serialization::check_frame_caps(frame, &self.config)?;
        let msg_id = frame.msg_id();
        let started = Instant::now();
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let remaining = timeout
                .checked_sub(started.elapsed())
                .ok_or(Error::Timeout)?;
            let owner = {
                let view = self.view.read().await;
                view.owner(target).cloned()
            }
            .ok_or(Error::NoView)?;
            if self.config.local_bypass && owner.node_id == self.me.node_id() {
                // Self-delivery bypass: straight to the local registry.
                // No pending entry — the envelope's `respond` oneshot is
                // the correlation, so the receive-path dedup machinery
                // has nothing to do here.
                match self
                    .run_local(frame, from, target, msg_id, expect, remaining)
                    .await
                {
                    Local::Done(result) => return result,
                    Local::Retry if attempt < self.config.send_attempts => {
                        tracing::debug!(attempt, "local delivery busy; refreshing view");
                        tokio::time::sleep(self.config.view_refresh_backoff).await;
                        continue;
                    }
                    Local::Retry => return Err(Error::PlacementExhausted),
                }
            }
            let (tx, mut rx) = oneshot::channel();
            self.pending.lock().expect("pending lock").insert(
                msg_id,
                PendingExchange {
                    from: from.clone(),
                    expect,
                    tx,
                },
            );
            // The dial + handshake rides the overall budget (R-MSG-8):
            // a stale membership row can point at a process that still
            // accepts TCP on its old port but never handshakes (graceful
            // shutdown keeps the listener until the node handle drops)
            // — an unbounded handshake would freeze the ask past its
            // deadline. Cancellation drops the half-open stream.
            match tokio::time::timeout(remaining, self.send_via_pool(&owner, frame.clone())).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    self.pending.lock().expect("pending lock").remove(&msg_id);
                    if attempt < self.config.send_attempts && retryable_send(&err) {
                        // Only a dead conn justifies a redial; `Busy` is
                        // queue backpressure on a healthy conn — closing
                        // it would discard other messages' in-flight
                        // frames (R-TRN-2).
                        if matches!(err, Error::Unreachable(_)) {
                            self.pool.close(&owner.node_id);
                        }
                        tracing::debug!(%err, attempt, "send attempt failed; refreshing");
                        tokio::time::sleep(self.config.view_refresh_backoff).await;
                        continue;
                    }
                    return Err(err);
                }
                Err(_elapsed) => {
                    // Overall deadline (R-MSG-8): terminal, like the
                    // reply wait below.
                    self.pending.lock().expect("pending lock").remove(&msg_id);
                    return Err(Error::Timeout);
                }
            }
            match tokio::time::timeout(remaining, &mut rx).await {
                Ok(Ok(Exchange::Done(result))) => return result,
                Ok(Ok(Exchange::Retry)) | Ok(Err(_)) => {
                    if attempt < self.config.send_attempts {
                        tracing::debug!(attempt, "retryable refusal; refreshing view");
                        tokio::time::sleep(self.config.view_refresh_backoff).await;
                        continue;
                    }
                    self.pending.lock().expect("pending lock").remove(&msg_id);
                    return Err(Error::PlacementExhausted);
                }
                Err(_elapsed) => {
                    // Overall deadline: terminal (R-MSG-8) — retrying on
                    // a dead clock only duplicates the delivery.
                    self.pending.lock().expect("pending lock").remove(&msg_id);
                    return Err(Error::Timeout);
                }
            }
        }
    }

    /// § 7 send step 2: resolve `owner`'s peer connection (lazy dial
    /// through the pool) and queue the frame.
    async fn send_via_pool(&self, owner: &Member, frame: Frame) -> Result<()> {
        let conn = self.peer_for(owner).await?;
        conn.try_send(frame)
    }

    /// Self-delivery (DESIGN § 7, `Config::local_bypass`): the envelope
    /// goes straight to the registry — no encode, no pool, no pending
    /// entry. Acceptance mirrors the connection receive path exactly:
    /// a tell resolves once the app accepted (ack-after-activation,
    /// R-MSG-4 / R-PLC-12), an ask awaits the handler's answer on the
    /// envelope's own `respond` oneshot. `Busy` (mailbox or activation
    /// saturation) maps to the same retryable path as the wire
    /// `Nack(Busy)`; refusal is terminal.
    async fn run_local(
        &self,
        frame: &Frame,
        from: &TargetId,
        target: &TargetId,
        msg_id: u64,
        expect: Expect,
        remaining: Duration,
    ) -> Local {
        let (tx, rx) = oneshot::channel();
        let (payload, respond) = match (frame, expect) {
            (Frame::Ask { payload, .. }, Expect::Answer) => (payload.clone(), Some(tx)),
            (Frame::Tell { payload, .. }, Expect::Ack) => (payload.clone(), None),
            // `run_exchange` only ever pairs an Ask frame with
            // `Expect::Answer` and a Tell frame with `Expect::Ack`.
            _ => unreachable!("exchange kind matches its frame"),
        };
        let envelope = Envelope {
            ctx: MsgCtx {
                from: Some(from.clone()),
                msg_id,
                epoch: None, // the owner stamps the granted epoch (§ 10).
            },
            payload,
            respond,
        };
        if let Err(err) = self.registry.dispatch(target.clone(), envelope).await {
            // Saturation is retryable (wire `Nack(Busy)` analogue);
            // `NotAccepted` — refusal or activation timeout — is not
            // (R-PLC-12).
            return if matches!(err, Error::Busy) {
                Local::Retry
            } else {
                Local::Done(Err(err))
            };
        }
        match expect {
            Expect::Ack => Local::Done(Ok(Vec::new())),
            Expect::Answer => match tokio::time::timeout(remaining, rx).await {
                Ok(Ok(Ok(bytes))) => Local::Done(Ok(bytes)),
                Ok(Ok(Err(diag))) => Local::Done(Err(Error::Remote(
                    String::from_utf8_lossy(&diag).into_owned(),
                ))),
                // The target halted mid-handler: answer the error the
                // wire path would have sent, not a silent timeout.
                Ok(Err(_)) => Local::Done(Err(Error::Remote(
                    String::from_utf8_lossy(DROPPED_REQUEST_DIAG).into_owned(),
                ))),
                // Overall deadline (R-MSG-8): terminal.
                Err(_) => Local::Done(Err(Error::Timeout)),
            },
        }
    }

    /// Lazy-dial helper (§ 7 send step 2).
    async fn peer_for(&self, owner: &Member) -> Result<Arc<PeerConn>> {
        self.pool.for_member(owner).await
    }

    /// R-ID-4 pre-flight: `from` must be a target this node hosts — an
    /// ephemeral id allocated here (valid by construction), or a domain
    /// id the current view places on this node.
    async fn check_hosted(&self, from: &TargetId) -> Result<()> {
        if self.registry.is_ephemeral(from) {
            return Ok(());
        }
        let view = self.view.read().await;
        match view.owner(from) {
            Some(owner) if owner.node_id == self.me.node_id() => Ok(()),
            _ => Err(Error::NotHosted),
        }
    }

    fn next_id(&self) -> u64 {
        self.next_msg_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Receive-path hook: an `Answer` frame whose `target` (= the
    /// request's `from` id) passed the ownership check here (§ 7
    /// receive). Pending lookup by `msg_id`; unknown/expired → discard
    /// quietly (late/duplicate/relocated ephemeral, R-MSG-7, R-PLC-10);
    /// known → resolve the waiter, first answer wins (R-MSG-6).
    pub(crate) fn on_answer(
        &self,
        msg_id: u64,
        target: TargetId,
        request_target: TargetId,
        status: AnswerStatus,
        payload: Vec<u8>,
    ) {
        let entry = self.pending.lock().expect("pending lock").remove(&msg_id);
        let Some(PendingExchange { from, expect, tx }) = entry else {
            tracing::trace!(
                msg_id,
                answer_target = ?target,
                "answer for no pending exchange; discarded"
            );
            return;
        };
        if expect != Expect::Answer {
            // An Answer arriving for a tell: protocol oddity upstream;
            // the tell already resolved on its Ack (entries are removed
            // on resolution, so this is a duplicate racing the removal).
            tracing::debug!(msg_id, "answer for a non-ask exchange; discarded");
            return;
        }
        if from != target {
            // Wrongly addressed reply (spoofed or stale routing): drop;
            // the real requester times out (R-MSG-7).
            tracing::debug!(
                msg_id,
                expected = ?from,
                got = ?target,
                "answer addressed to a different from-id; discarded"
            );
            return;
        }
        let result = match status {
            AnswerStatus::Ok => Ok(payload),
            AnswerStatus::Error => Err(Error::Remote(
                String::from_utf8_lossy(&payload).into_owned(),
            )),
        };
        tracing::trace!(msg_id, echo = ?request_target, "ask answer resolved");
        let _ = tx.send(Exchange::Done(result));
    }

    /// Connection-local `Ack` (tell accepted, R-MSG-4): resolve the
    /// matching pending tell. Unknown ids = late/duplicate → discard.
    pub(crate) fn on_ack(&self, msg_id: u64) {
        let mut pending = self.pending.lock().expect("pending lock");
        let Some(entry) = pending.get(&msg_id) else {
            return; // late or duplicate Ack
        };
        if entry.expect != Expect::Ack {
            tracing::debug!(msg_id, "Ack for an ask exchange; ignored");
            return;
        }
        let entry = pending.remove(&msg_id).expect("just checked");
        let _ = entry.tx.send(Exchange::Done(Ok(Vec::new())));
    }

    /// Connection-local `Nack`: retryable reasons hand `Retry` to the
    /// attempt loop (R-MSG-4/5); the rest resolve terminal
    /// (`NotAccepted`, R-PLC-12).
    pub(crate) fn on_nack(&self, msg_id: u64, reason: NackReason) {
        if let Some(PendingExchange { tx, .. }) =
            self.pending.lock().expect("pending lock").remove(&msg_id)
        {
            let resolution = if reason.retryable() {
                Exchange::Retry
            } else {
                Exchange::Done(Err(Error::NotAccepted))
            };
            let _ = tx.send(resolution);
        }
    }

    /// Hand an `Answer` to the routing task (§ 7 receive: answers are
    /// routed frames, they leave via the ordinary placement-based send
    /// path). Queue full = backpressure (await); closed = client gone.
    pub(crate) async fn route_reply(&self, frame: Frame) -> Result<()> {
        self.reply_tx.send(frame).await.map_err(|_| Error::Shutdown)
    }

    /// The routing task's leg: route an `Answer` to the node hosting its
    /// `target` (the request's `from` id) with the standard attempt
    /// budget. An answer that cannot be routed surfaces in the
    /// requester's timeout.
    async fn route_reply_frame(&self, frame: Frame) -> Result<()> {
        let target = match &frame {
            Frame::Answer { target, .. } => target,
            other => {
                return Err(Error::Config(format!(
                    "route_reply expects an Answer, got {other:?}"
                )));
            }
        };
        let mut last = Error::PlacementExhausted;
        for attempt in 0..self.config.send_attempts {
            if attempt > 0 {
                tokio::time::sleep(self.config.view_refresh_backoff).await;
            }
            let owner = {
                let view = self.view.read().await;
                view.owner(target).cloned()
            }
            .ok_or(Error::NoView)?;
            match self.send_via_pool(&owner, frame.clone()).await {
                Ok(()) => return Ok(()),
                Err(err) if retryable_send(&err) => {
                    if matches!(err, Error::Unreachable(_)) {
                        self.pool.close(&owner.node_id);
                    }
                    last = err;
                }
                Err(err) => return Err(err),
            }
        }
        Err(last)
    }

    /// Drop every pending exchange with `Shutdown` (node shutdown,
    /// R-OPS-2).
    pub(crate) async fn fail_pending(&self) {
        let drained: Vec<_> = self.pending.lock().expect("pending lock").drain().collect();
        for (_, exchange) in drained {
            let _ = exchange.tx.send(Exchange::Done(Err(Error::Shutdown)));
        }
    }
}

/// Whether a failed send attempt may be retried (R-MSG-4/5): transport
/// failures and backpressure yes, refusals and cap violations never.
fn retryable_send(err: &Error) -> bool {
    matches!(err, Error::Unreachable(_) | Error::Busy)
}

/// Builder returned by [`Client::ask_with`]: per-call overrides, awaited
/// directly.
pub struct AskBuilder<'a> {
    client: &'a Client,
    from: &'a TargetId,
    target: TargetId,
    payload: Vec<u8>,
    timeout: Option<Duration>,
}

impl<'a> AskBuilder<'a> {
    /// Override the ask timeout for this call.
    pub fn timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

impl<'a> std::future::IntoFuture for AskBuilder<'a> {
    type Output = Result<Vec<u8>>;
    type IntoFuture =
        std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>>> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        let timeout = self.timeout.unwrap_or(self.client.config.ask_timeout);
        Box::pin(
            self.client
                .ask_impl(self.from, self.target, self.payload, timeout),
        )
    }
}
