//! Per-peer connection plumbing (DESIGN § 8): [`PeerConn`] — one live
//! connection with its reader/writer task pair and bounded outbound
//! queue — and [`PeerPool`], one conn per live member, dialed lazily by
//! the side with traffic, closed on view change (R-TRN-2, R-MEM-6).
//!
//! Per connection: a reader task (decode → dispatch through the node's
//! [`Router`], DESIGN § 7 receive path), a writer task draining a
//! bounded `mpsc` queue (`peer_queue_frames`, backpressure per
//! R-TRN-2/R-MSG-8), and handshake validation before any routed frame is
//! honored (R-TRN-3). Both tasks also select the node's stop signal so
//! `shutdown` unwinds every connection without depending on peer EOF.
//!
//! Reconnect backoff and idle `Ping`/`Pong` keepalive are not yet
//! implemented (recorded deviation, examples/benchmark DESIGN): a dead conn
//! surfaces as a send error, and the client's retry path redials.

use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, Ordering},
};

use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    sync::{RwLock, mpsc, oneshot, watch},
    task::JoinHandle,
};

use crate::{
    Config, HandshakePolicy,
    api::Client,
    core::{Error, NodeIdentity, Result, TargetId},
    mapping::ClusterView,
    routing::{Envelope, MsgCtx, Registry},
    serialization::{AnswerStatus, Frame, NackReason, check_frame_caps, decode, encode, frame_len},
    topology::Member,
    transport::{PeerStream, Transport},
};

/// The node's receive-path router: everything a connection needs to turn
/// decoded frames into delivery, answers and correlation updates
/// (DESIGN § 7 receive path). Shared by all connections of one node.
pub(crate) struct Router {
    /// This node's identity (Hello replies, ownership comparison).
    pub(crate) me: NodeIdentity,
    pub(crate) config: Config,
    /// Placement basis for the ownership check (§ 7 receive step 1).
    pub(crate) view: Arc<RwLock<ClusterView>>,
    /// Live-target delivery (activation + mailboxes).
    pub(crate) registry: Arc<Registry>,
    /// Pending-ask correlation and the routed-send path for answers.
    pub(crate) client: Arc<Client>,
    /// Set once shutdown began: routed frames are refused with
    /// `NotAccepted` (§ 11 stop-accepting).
    pub(crate) shutting_down: AtomicBool,
    /// Node stop signal; every conn task selects on it.
    pub(crate) stop: watch::Receiver<bool>,
}

/// A receive-path refusal the transport turns into a `Nack`: the reason
/// plus the optional believed-owner hint.
type Refusal = (NackReason, Option<String>);

/// Answer diagnostic for a request whose target halted before the
/// handler resolved it (the requester gets an error, not a timeout).
pub(crate) const DROPPED_REQUEST_DIAG: &[u8] = b"target dropped the request";

impl Router {
    /// `true` once the node is shutting down.
    pub(crate) fn is_stopping(&self) -> bool {
        self.shutting_down.load(Ordering::Relaxed)
    }

    /// § 7 receive step 1: the receiver applies the ownership check and
    /// answers `NotOwner` + believed-owner hint when it does not host
    /// `target`. Returns the refusal to send, or `Ok(())` when the
    /// target is ours.
    async fn ownership_check(&self, target: &TargetId) -> std::result::Result<(), Refusal> {
        let view = self.view.read().await;
        match view.owner(target) {
            None => Err((NackReason::NotAccepted, None)),
            Some(owner) if owner.node_id == self.me.node_id() => Ok(()),
            Some(owner) => Err((NackReason::NotOwner, Some(owner.node_id.clone()))),
        }
    }

    /// Handle one decoded frame on a connection whose outbound queue is
    /// `reply` (connection-local `Ack`/`Nack`/`Pong` go back there;
    /// ask *answers* are routed frames — they leave via the ordinary
    /// placement-based send path, not this connection, § 6/§ 7).
    pub(crate) async fn handle_frame(&self, frame: Frame, reply: &mpsc::Sender<Frame>) {
        match frame {
            Frame::Ping => {
                let _ = reply.try_send(Frame::Pong);
            }
            Frame::Pong => {}
            Frame::Ack { msg_id } => self.client.on_ack(msg_id),
            Frame::Nack { msg_id, reason, .. } => self.client.on_nack(msg_id, reason),
            Frame::Answer {
                msg_id,
                from,
                target,
                status,
                payload,
            } => {
                // Routed reply: the receiver's `target` (the request's
                // `from` id) must be hosted here.
                if let Err((reason, hint)) = self.ownership_check(&target).await {
                    let _ = reply.try_send(Frame::Nack {
                        msg_id,
                        reason,
                        hint,
                    });
                    return;
                }
                self.client.on_answer(msg_id, target, from, status, payload);
            }
            Frame::Tell {
                msg_id,
                from,
                target,
                payload,
            } => {
                if let Err((reason, hint)) = self.accept_refusal(&target).await {
                    let _ = reply.try_send(Frame::Nack {
                        msg_id,
                        reason,
                        hint,
                    });
                    return;
                }
                let envelope = Envelope {
                    ctx: MsgCtx {
                        from: Some(from),
                        msg_id,
                        epoch: None, // the owner stamps the granted epoch (§ 10).
                    },
                    payload,
                    respond: None,
                };
                match self.registry.dispatch(target, envelope).await {
                    // Ack only after acceptance (R-MSG-4, R-PLC-12).
                    Ok(()) => {
                        let _ = reply.try_send(Frame::Ack { msg_id });
                    }
                    Err(err) => {
                        let _ = reply.try_send(Frame::Nack {
                            msg_id,
                            reason: nack_reason(&err),
                            hint: None,
                        });
                    }
                }
            }
            Frame::Ask {
                msg_id,
                from,
                target,
                payload,
            } => {
                if let Err((reason, hint)) = self.accept_refusal(&target).await {
                    let _ = reply.try_send(Frame::Nack {
                        msg_id,
                        reason,
                        hint,
                    });
                    return;
                }
                let (tx, rx) = oneshot::channel();
                let envelope = Envelope {
                    ctx: MsgCtx {
                        from: Some(from.clone()),
                        msg_id,
                        epoch: None,
                    },
                    payload,
                    respond: Some(tx),
                };
                match self.registry.dispatch(target.clone(), envelope).await {
                    Ok(()) => {
                        // The handler runs on the target's mailbox task;
                        // awaiting `respond` here would head-of-line block
                        // this reader, so the answer rides its own task
                        // (R-MSG-10: no ordering to preserve).
                        let client = Arc::clone(&self.client);
                        tokio::spawn(async move {
                            let (status, payload) = match rx.await {
                                Ok(Ok(bytes)) => (AnswerStatus::Ok, bytes),
                                Ok(Err(diag)) => (AnswerStatus::Error, diag),
                                // The target halted mid-handler: answer
                                // an error so the requester doesn't just
                                // time out.
                                Err(_) => (AnswerStatus::Error, DROPPED_REQUEST_DIAG.to_vec()),
                            };
                            let answer = Frame::Answer {
                                msg_id,
                                from: target,
                                target: from,
                                status,
                                payload,
                            };
                            if let Err(err) = client.route_reply(answer).await {
                                tracing::warn!(%err, msg_id, "ask answer could not be routed");
                            }
                        });
                    }
                    Err(err) => {
                        let _ = reply.try_send(Frame::Nack {
                            msg_id,
                            reason: nack_reason(&err),
                            hint: None,
                        });
                    }
                }
            }
            Frame::Hello { .. } => {
                // Hello is consumed by the handshake; a second one is a
                // protocol violation.
                tracing::warn!("unexpected Hello after handshake; closing connection");
            }
        }
    }

    /// Refusal for an inbound routed message: reserved `:swim`/`:state`
    /// ids are gossip-plane traffic and never served on the fabric
    /// port (§ 21.4); shutdown first (stop accepting, § 11), then the
    /// ownership check (§ 7).
    async fn accept_refusal(&self, target: &TargetId) -> std::result::Result<(), Refusal> {
        #[cfg(feature = "replicated")]
        if target
            .as_bytes()
            .starts_with(crate::serialization::replicated::RESERVED_PREFIX)
        {
            return Err((NackReason::NotAccepted, None));
        }
        if self.is_stopping() {
            return Err((NackReason::NotAccepted, None));
        }
        self.ownership_check(target).await
    }
}

/// Map a delivery failure onto the wire's refusal reason. Only mailbox
/// fullness is retryable; everything else (refusal, caps, shutdown) is
/// terminal for this send.
fn nack_reason(err: &Error) -> NackReason {
    match err {
        Error::Busy => NackReason::Busy,
        _ => NackReason::NotAccepted,
    }
}

/// `true` when `hello`'s boot id matches the view's row for the peer
/// (R-TRN-3 incarnation check; policy on mismatch is
/// `Config::handshake_policy`, Q3).
fn boot_matches(member: &Member, hello: &[u8; 16]) -> bool {
    uuid::Uuid::parse_str(&member.boot_id).is_ok_and(|row| row.as_bytes() == hello)
}

/// This node's `Hello` preamble frame.
fn hello_of(me: &NodeIdentity) -> Frame {
    Frame::Hello {
        node_name: me.node_id().to_owned(),
        boot_id: *me.boot_id().as_bytes(),
    }
}

/// A live peer connection: the writer task's queue handle plus the
/// reader/writer task pair. Created after the `Hello` handshake validated
/// the peer (R-TRN-3: `(name, boot_id)` compared against the view;
/// strict rejection is `Config::handshake_policy`, Q3).
pub(crate) struct PeerConn {
    /// Caps applied on the send side (the peer enforces them on receive).
    config: Config,
    /// Queue of frames awaiting write; bounded by `peer_queue_frames`
    /// (a full queue is backpressure on our side, R-MSG-8).
    outbound: mpsc::Sender<Frame>,
    /// Reader + writer tasks (join handles kept for shutdown/drain).
    _tasks: (JoinHandle<()>, JoinHandle<()>),
}

impl PeerConn {
    /// Dialer side: perform the `Hello` handshake and serve the
    /// connection, dispatching decoded frames through `router`. The
    /// handshake runs before returning: the dialer must not hand out a
    /// conn whose peer identity is unvalidated (R-TRN-3).
    pub(crate) async fn dial(
        stream: Box<dyn PeerStream>,
        peer: &Member,
        router: Arc<Router>,
    ) -> Result<Self> {
        let (mut reader_stream, writer_stream) = tokio::io::split(stream);
        let (outbound, inbound_queue) = mpsc::channel(router.config.peer_queue_frames);
        // Hello first: queued before the writer task exists, so it is the
        // first frame on the wire.
        outbound
            .try_send(hello_of(&router.me))
            .map_err(|_| Error::Unreachable("conn queue full at dial".into()))?;
        let writer = spawn_writer(writer_stream, inbound_queue, router.stop.clone());
        // Validate the peer's Hello before serving (failure → the dial
        // fails; the client's retry path redials). The read rides the
        // dial budget: a listener that still accepts on a dead node's
        // stale address (shutdown keeps it until the handle drops) must
        // not park the dialer in an unbounded handshake read.
        let mut buf = Vec::with_capacity(64);
        let mut tmp = [0u8; 512];
        let hello = tokio::time::timeout(
            router.config.connect_timeout,
            read_frame(&mut reader_stream, &mut buf, &mut tmp, &router),
        )
        .await
        .ok()
        .flatten();
        match hello {
            Some(Frame::Hello { node_name, boot_id }) => {
                Self::validate_handshake(&router, peer, &node_name, &boot_id)?;
            }
            Some(other) => {
                return Err(Error::Unreachable(format!(
                    "{}: framed before Hello ({other:?})",
                    peer.node_id
                )));
            }
            None => {
                return Err(Error::Unreachable(format!(
                    "{}: handshake failed",
                    peer.node_id
                )));
            }
        }
        let reader = {
            let router = Arc::clone(&router);
            let outbound = outbound.clone();
            let peer_name = peer.node_id.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(64);
                let mut tmp = [0u8; 512];
                while let Some(frame) =
                    read_frame(&mut reader_stream, &mut buf, &mut tmp, &router).await
                {
                    router.handle_frame(frame, &outbound).await;
                }
                tracing::debug!(peer = %peer_name, "peer connection closed");
            })
        };
        Ok(Self {
            config: router.config,
            outbound,
            _tasks: (reader, writer),
        })
    }

    /// Accept side: wait for the dialer's `Hello`, validate it against
    /// the view, reply with our own, then serve. Not pooled — inbound
    /// conns answer connection-local frames only; routed frames always
    /// leave through the pooled dialed conn (§ 8).
    pub(crate) async fn accepted(stream: Box<dyn PeerStream>, router: Arc<Router>) {
        let (mut reader_stream, writer_stream) = tokio::io::split(stream);
        let (outbound, inbound_queue) = mpsc::channel(router.config.peer_queue_frames);
        let writer = spawn_writer(writer_stream, inbound_queue, router.stop.clone());
        let mut buf = Vec::with_capacity(64);
        let mut tmp = [0u8; 512];
        let (peer_name, peer_boot) =
            match read_frame(&mut reader_stream, &mut buf, &mut tmp, &router).await {
                Some(Frame::Hello { node_name, boot_id }) => (node_name, boot_id),
                Some(other) => {
                    tracing::debug!(frame = ?other, "framed before Hello; dropping connection");
                    return;
                }
                None => return,
            };
        // Validate against the view (R-TRN-3). A name the view does not
        // know is tolerated under `LogAndServe` (a peer may be fresher
        // than the store): its traffic still faces the ownership check.
        let view = router.view.read().await;
        let row = view.members().iter().find(|m| m.node_id == peer_name);
        match row {
            None => {
                if router.config.handshake_policy == HandshakePolicy::Reject {
                    tracing::warn!(
                        peer = %peer_name,
                        "Hello from node absent from the view; refusing"
                    );
                    return;
                }
                tracing::debug!(peer = %peer_name, "Hello from node absent from the view");
            }
            Some(member) if !boot_matches(member, &peer_boot) => {
                match router.config.handshake_policy {
                    HandshakePolicy::Reject => {
                        tracing::warn!(peer = %peer_name, "Hello boot id ≠ view row; refusing");
                        return;
                    }
                    HandshakePolicy::LogAndServe => {
                        tracing::warn!(
                            peer = %peer_name,
                            "Hello boot id ≠ view row; serving anyway"
                        );
                    }
                }
            }
            Some(_) => {}
        }
        drop(view);
        // Reply our Hello, then serve.
        if outbound.try_send(hello_of(&router.me)).is_err() {
            return;
        }
        // The reader loop owns the outbound queue: the connection lives
        // exactly as long as its stream. EOF or the stop signal ends the
        // reader, dropping the queue closes it, and the writer drains
        // and exits — no owner outside this call is needed (§ 8).
        while let Some(frame) = read_frame(&mut reader_stream, &mut buf, &mut tmp, &router).await {
            router.handle_frame(frame, &outbound).await;
        }
        tracing::debug!(peer = %peer_name, "accepted connection closed");
        drop(outbound);
        let _ = writer.await;
    }

    /// R-TRN-3: the dialed peer must present the view row's name, and
    /// its boot id per `handshake_policy` (Q3).
    fn validate_handshake(
        router: &Router,
        peer: &Member,
        node_name: &str,
        boot_id: &[u8; 16],
    ) -> Result<()> {
        if node_name != peer.node_id {
            return Err(Error::Unreachable(format!(
                "dialed {}, peer identified as {node_name}",
                peer.node_id
            )));
        }
        if !boot_matches(peer, boot_id) {
            match router.config.handshake_policy {
                HandshakePolicy::Reject => {
                    return Err(Error::Unreachable(format!(
                        "{node_name}: Hello boot id ≠ view row"
                    )));
                }
                HandshakePolicy::LogAndServe => {
                    tracing::warn!(peer = node_name, "Hello boot id ≠ view row; serving anyway");
                }
            }
        }
        Ok(())
    }

    /// Queue `frame` for the peer; `Busy`/backpressure surfaces when the
    /// bounded queue is full (the client's retry path treats
    /// `Busy`/`Unreachable` as retryable and drops the conn for redial).
    pub(crate) fn try_send(&self, frame: Frame) -> Result<()> {
        check_frame_caps(&frame, &self.config)?;
        match self.outbound.try_send(frame) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => Err(Error::Busy),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Err(Error::Unreachable("peer connection closed".into()))
            }
        }
    }

    /// Abort the tasks (pool teardown / departed member): dropping the
    /// outbound sender ends the writer; the reader ends on the stop
    /// signal or EOF.
    pub(crate) fn abort(&self) {
        self._tasks.0.abort();
        self._tasks.1.abort();
    }
}

/// The writer task: drain the frame queue, encode, write through. Exits
/// on queue close, write failure, or the node's stop signal.
fn spawn_writer(
    mut stream: tokio::io::WriteHalf<Box<dyn PeerStream>>,
    mut queue: mpsc::Receiver<Frame>,
    mut stop: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut scratch = Vec::with_capacity(1024);
        loop {
            let frame = tokio::select! { biased;
                _ = stop.wait_for(|stopping| *stopping) => break,
                next = queue.recv() => match next {
                    Some(frame) => frame,
                    None => break,
                },
            };
            scratch.clear();
            encode(&frame, &mut scratch);
            if let Err(err) = stream.write_all(&scratch).await {
                tracing::debug!(%err, "peer write failed; closing connection");
                break;
            }
        }
    })
}

/// Read exactly one frame from `stream` into `buf` (framing loop: read →
/// scan length → wait for more bytes), or `None` at EOF / protocol
/// error / node stop. A `frame_len` `Err` (malformed or over cap) closes
/// the connection: without a declared body length the stream cannot be
/// resynchronized (examples/benchmark DESIGN deviation 4).
async fn read_frame<R>(
    stream: &mut R,
    buf: &mut Vec<u8>,
    tmp: &mut [u8],
    router: &Router,
) -> Option<Frame>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut stop = router.stop.clone();
    loop {
        // Scan what we have: complete → decode; over cap / malformed →
        // close; incomplete → read more.
        match frame_len(buf, &router.config) {
            Ok(Some(len)) => {
                let frame = match decode(&buf[..len]) {
                    Ok(frame) => frame,
                    Err(err) => {
                        tracing::debug!(%err, "undecodable frame; closing connection");
                        return None;
                    }
                };
                buf.drain(..len);
                return Some(frame);
            }
            Ok(None) => {}
            Err(err) => {
                tracing::debug!(%err, "frame framing error; closing connection");
                return None;
            }
        }
        tokio::select! { biased;
            _ = stop.wait_for(|stopping| *stopping) => return None,
            read = stream.read(tmp) => match read {
                Ok(0) => return None, // EOF
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(err) => {
                    tracing::debug!(%err, "peer read failed; closing connection");
                    return None;
                }
            },
        }
    }
}

/// The peer connection pool: one [`PeerConn`] per live member, keyed by
/// node name; dialed lazily, closed on view change (R-TRN-2, R-MEM-6).
pub(crate) struct PeerPool {
    /// The establishment seam dials through (TCP or loopback).
    transport: Arc<dyn Transport>,
    /// The node's router, installed after construction (it needs the
    /// pool itself); `Weak` so the pool never keeps the node alive.
    router: std::sync::OnceLock<Weak<Router>>,
    conns: std::sync::Mutex<std::collections::HashMap<String, Arc<PeerConn>>>,
}

impl PeerPool {
    /// Pool dialing through `transport`.
    pub(crate) fn new(transport: Arc<dyn Transport>) -> Arc<Self> {
        Arc::new(Self {
            transport,
            router: std::sync::OnceLock::new(),
            conns: std::sync::Mutex::new(std::collections::HashMap::new()),
        })
    }

    /// Install the node's router (call once, after `Client` + `Router`
    /// exist and before serving).
    pub(crate) fn set_router(&self, router: &Arc<Router>) {
        let _ = self.router.set(Arc::downgrade(router));
    }

    /// The connection to `member`, dialing (once) if absent.
    pub(crate) async fn for_member(&self, member: &Member) -> Result<Arc<PeerConn>> {
        if let Some(conn) = self.conns.lock().expect("pool lock").get(&member.node_id) {
            return Ok(Arc::clone(conn));
        }
        let router = self
            .router
            .get()
            .and_then(Weak::upgrade)
            .ok_or(Error::Shutdown)?;
        let stream = self.transport.dial(&member.address).await?;
        let conn = Arc::new(PeerConn::dial(stream, member, Arc::clone(&router)).await?);
        let mut conns = self.conns.lock().expect("pool lock");
        // A racing dial may have inserted one meanwhile: keep the first,
        // drop the extra (its tasks end on stop/EOF).
        Ok(Arc::clone(
            conns.entry(member.node_id.clone()).or_insert(conn),
        ))
    }

    /// Drop the connection to `node_name` (poll loop post-view swap, or
    /// after a send failure that marks the conn dead).
    pub(crate) fn close(&self, node_name: &str) {
        if let Some(conn) = self.conns.lock().expect("pool lock").remove(node_name) {
            conn.abort();
        }
    }

    /// Drop every connection (graceful shutdown).
    pub(crate) fn close_all(&self) {
        let mut conns = self.conns.lock().expect("pool lock");
        for (_, conn) in conns.drain() {
            conn.abort();
        }
    }
}
