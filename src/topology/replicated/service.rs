//! The gossip service (§ 21.4): the **second TCP listener** carrying
//! the SWIM envelopes (`:swim`, `Tell` + `Ack`) and the lease digest
//! exchange (`:state`, `Ask` → `Answer`) as ordinary § 6 frames, with
//! its own accept loop and connection pool.
//!
//! The plane is deliberately not the fabric's Router: gossip talks to
//! arbitrary members by design (placement would NACK it), the § 8
//! `Hello` handshake here **accepts unknown names** (join bootstrap —
//! SWIM itself validates membership, § 21.5), and `Answer` correlation
//! is connection-local — the fabric client's pending table has no
//! place for reserved targets (recorded deviation from § 21.4's
//! "rides the existing pending-ask correlation"; same wire protocol
//! though). Caps are the gossip plane's own: foca member feeds and
//! full-table answers are internal traffic, far roomier than app
//! payloads (§ 21.1: SWIM probes must never queue behind 1 MiB
//! payloads).

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _, ReadHalf, WriteHalf},
    sync::{mpsc, oneshot},
};

use crate::{
    Config,
    core::{Error, NodeIdentity, Result, TargetId},
    serialization::{
        AnswerStatus, Frame, NackReason, decode, encode, frame_len,
        replicated::{
            STATE_TARGET, SWIM_TARGET, WireLeaseRow, read_state_exchange, write_state_exchange,
        },
    },
    topology::replicated::{
        state::LeaseReplica,
        swim::{SwimEvent, SwimShared},
    },
    transport::{PeerStream, TcpTransport, Transport},
};

/// Queue depth of one gossip connection's writer. Gossip frames are
/// small and paced by the SWIM timers; a full queue is backpressure —
/// foca retransmits a dropped swim envelope, and a failed `:state`
/// ask is retried on the next anti-entropy tick.
const CONN_QUEUE: usize = 128;

/// Payload ceiling of the gossip plane: a full lease-table answer plus
/// foca member feeds, with margin — internal traffic, decoupled from
/// the fabric's `max_payload_len` on purpose.
const GOSSIP_MAX_PAYLOAD: usize = 8 * 1024 * 1024;

/// Read-buffer chunk of the framed reader (frames are reassembled
/// until `frame_len` reports a whole one).
const READ_CHUNK: usize = 16 * 1024;

type PendingReply = oneshot::Sender<Result<(u64, Vec<WireLeaseRow>)>>;

/// One pooled **dialed** connection: writer queue and the
/// connection-local pending-ask table, plus a generation so a dying
/// connection removes only its own slot (a redial may have replaced
/// it). Accepted connections are not pooled — they exist to serve;
/// their replies ride their own writer queue.
struct ConnSlot {
    outbound: mpsc::Sender<Frame>,
    pending: Mutex<HashMap<u64, PendingReply>>,
    generation: u64,
}

impl ConnSlot {
    fn fail_pending(&self, err: &str) {
        let mut pending = self.pending.lock().expect("gossip pending lock");
        for (_, reply) in pending.drain() {
            let _ = reply.send(Err(Error::Unreachable(err.to_string())));
        }
    }
}

/// The gossip plane's listener + dial pool. One per node, created by
/// [`ReplicatedStore::bind`](super::ReplicatedStore::bind).
pub(crate) struct GossipService {
    transport: Arc<TcpTransport>,
    local: SocketAddr,
    /// Frame caps for this plane (a `Config` because that is the
    /// codec's cap bundle; only the size fields are consulted).
    frame_cfg: Config,
    swim: mpsc::Sender<SwimEvent>,
    replica: Arc<Mutex<LeaseReplica>>,
    shared: Arc<SwimShared>,
    /// Our node name, as the `Hello` name and the `from` field of
    /// gossip frames (the reserved dispatch ignores `from` — the foca
    /// header inside carries the real identity).
    from: TargetId,
    boot: [u8; 16],
    conns: Mutex<HashMap<SocketAddr, Arc<ConnSlot>>>,
    generations: AtomicU64,
    msg_ids: AtomicU64,
    /// Weak back-reference for connection tasks (they must not keep
    /// the service — and with it the store — alive).
    this: std::sync::OnceLock<std::sync::Weak<Self>>,
}

/// The address this node is **known by** on the gossip plane: an
/// unspecified bind (`0.0.0.0` / `::` — the container posture) surfaces
/// as the fabric host with the gossip port, because that is the only
/// address peers can dial and the headless-Service self record can
/// match exactly (R-SED-5). A concrete bind is returned unchanged.
fn concrete_local(local: SocketAddr, fabric: SocketAddr) -> SocketAddr {
    if local.ip().is_unspecified() && !fabric.ip().is_unspecified() {
        SocketAddr::new(fabric.ip(), local.port())
    } else {
        local
    }
}

impl GossipService {
    /// Bind the gossip listener and spawn the accept loop. `fabric` is
    /// this node's fabric advertise address — the host an unspecified
    /// gossip bind is surfaced as in the swarm identity.
    pub(crate) async fn bind(
        me: &NodeIdentity,
        gossip_addr: SocketAddr,
        fabric: SocketAddr,
        connect_timeout: Duration,
        swim: mpsc::Sender<SwimEvent>,
        replica: Arc<Mutex<LeaseReplica>>,
        shared: Arc<SwimShared>,
    ) -> Result<Arc<Self>> {
        let transport =
            Arc::new(TcpTransport::bind(&gossip_addr.to_string(), connect_timeout).await?);
        let bound: SocketAddr = transport
            .local_addr()?
            .parse()
            .map_err(|e| Error::Config(format!("gossip local address: {e}")))?;
        let local = concrete_local(bound, fabric);
        let service = Arc::new(Self {
            transport,
            local,
            frame_cfg: Config {
                max_target_len: 64 * 1024,
                max_payload_len: GOSSIP_MAX_PAYLOAD,
                max_frame_len: GOSSIP_MAX_PAYLOAD + 4096,
                ..Config::default()
            },
            swim,
            replica,
            shared,
            from: TargetId::new(me.node_id().as_bytes().to_vec()),
            boot: *me.boot_id().as_bytes(),
            conns: Mutex::new(HashMap::new()),
            generations: AtomicU64::new(1),
            msg_ids: AtomicU64::new(1),
            this: std::sync::OnceLock::new(),
        });
        let _ = service.this.set(Arc::downgrade(&service));
        let svc = Arc::clone(&service);
        tokio::spawn(async move { svc.accept_loop().await });
        Ok(service)
    }

    /// The resolved bind address (the `:0` case is stamped into the
    /// swarm identity with this).
    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// Fire a `Tell` to `to`'s `:swim` target carrying a foca
    /// envelope. Spawns per send: `Runtime::send_to` is synchronous
    /// and must never block the swim loop; foca's own retransmission
    /// covers a failed delivery.
    pub(crate) fn send_swim(self: &Arc<Self>, to: SocketAddr, payload: Vec<u8>) {
        let service = Arc::clone(self);
        tokio::spawn(async move {
            let frame = Frame::Tell {
                msg_id: service.next_msg_id(),
                from: service.from.clone(),
                target: TargetId::new(SWIM_TARGET.to_vec()),
                payload,
            };
            match service.dial_conn(to).await {
                Ok(slot) => {
                    if slot.outbound.send(frame).await.is_err() {
                        tracing::debug!(peer = %to, "gossip swim frame dropped (conn closed)");
                    }
                }
                Err(err) => {
                    tracing::debug!(%err, peer = %to, "gossip dial failed");
                }
            }
        });
    }

    /// Ask `to` for its `:state` exchange (our digest in, their
    /// digest + rows-back-if-differing out). Correlation is
    /// connection-local: the `Answer` arrives on the same connection.
    pub(crate) async fn state_ask(
        self: &Arc<Self>,
        to: SocketAddr,
        our_hash: u64,
        timeout: Duration,
    ) -> Result<(u64, Vec<WireLeaseRow>)> {
        let slot = self.dial_conn(to).await?;
        let msg_id = self.next_msg_id();
        let (reply_tx, reply_rx) = oneshot::channel();
        slot.pending
            .lock()
            .expect("gossip pending lock")
            .insert(msg_id, reply_tx);
        let mut payload = Vec::with_capacity(8);
        write_state_exchange(&mut payload, our_hash, &[]);
        let frame = Frame::Ask {
            msg_id,
            from: self.from.clone(),
            target: TargetId::new(STATE_TARGET.to_vec()),
            payload,
        };
        if slot.outbound.send(frame).await.is_err() {
            slot.pending
                .lock()
                .expect("gossip pending lock")
                .remove(&msg_id);
            return Err(Error::Unreachable(format!(
                "gossip send to {to}: conn closed"
            )));
        }
        tokio::time::timeout(timeout, reply_rx)
            .await
            .map_err(|_| Error::Unreachable(format!("gossip :state ask to {to} timed out")))?
            .map_err(|_| Error::Unreachable(format!("gossip conn to {to} died")))?
    }

    /// Close dialed connections to addresses outside `keep`
    /// (R-MEM-6 for the gossip plane: conns to departed members close
    /// when the projection changes).
    pub(crate) fn close_stale(&self, keep: &[SocketAddr]) {
        let stale: Vec<SocketAddr> = {
            let conns = self.conns.lock().expect("gossip conns lock");
            conns
                .keys()
                .filter(|addr| **addr != self.local && !keep.contains(addr))
                .copied()
                .collect()
        };
        for addr in stale {
            // Dropping the pool reference closes the writer queue
            // once the connection tasks release theirs; the read task
            // ends on EOF and fails the pending asks itself.
            if let Some(slot) = self.conns.lock().expect("gossip conns lock").remove(&addr) {
                slot.fail_pending("peer left the view");
            }
        }
    }

    fn next_msg_id(&self) -> u64 {
        self.msg_ids.fetch_add(1, Ordering::Relaxed)
    }

    /// The pooled connection to `to`, dialing on demand. Two-phase
    /// pool check so no lock guard is held across the dial; a lost
    /// dial race drops the loser's connection.
    async fn dial_conn(self: &Arc<Self>, to: SocketAddr) -> Result<Arc<ConnSlot>> {
        if let Some(slot) = self
            .conns
            .lock()
            .expect("gossip conns lock")
            .get(&to)
            .filter(|s| !s.outbound.is_closed())
            .cloned()
        {
            return Ok(slot);
        }
        let stream = self.transport.dial(&to.to_string()).await?;
        let generation = self.generations.fetch_add(1, Ordering::Relaxed);
        let (mut rd, mut wr) = tokio::io::split(stream);
        let (outbound, replies) = mpsc::channel::<Frame>(CONN_QUEUE);
        let slot = Arc::new(ConnSlot {
            outbound,
            pending: Mutex::new(HashMap::new()),
            generation,
        });
        // Hello first on a dialed connection (§ 8); the listener here
        // accepts any well-formed one, unknown names included.
        let mut hello = Vec::new();
        encode(
            &Frame::Hello {
                node_name: String::from_utf8_lossy(self.from.as_bytes()).into_owned(),
                boot_id: self.boot,
            },
            &mut hello,
        );
        {
            let mut conns = self.conns.lock().expect("gossip conns lock");
            if let Some(existing) = conns.get(&to).filter(|s| !s.outbound.is_closed()).cloned() {
                return Ok(existing); // lost the dial race; drop ours
            }
            conns.insert(to, Arc::clone(&slot));
        }
        tokio::spawn(async move {
            let _ = wr.write_all(&hello).await;
            write_loop(to, &mut wr, replies).await;
        });
        let this = self.this.get().expect("self weak set at bind").clone();
        let task_slot = Arc::clone(&slot);
        tokio::spawn(async move {
            read_loop(this.clone(), to, &mut rd, &task_slot).await;
            task_slot.fail_pending("gossip connection closed");
            // Remove the pool entry only if it is still ours.
            if let Some(service) = this.upgrade() {
                let mut conns = service.conns.lock().expect("gossip conns lock");
                if conns.get(&to).is_some_and(|s| s.generation == generation) {
                    conns.remove(&to);
                }
            }
        });
        Ok(slot)
    }

    async fn accept_loop(self: Arc<Self>) {
        loop {
            match self.transport.accept().await {
                Ok(stream) => {
                    let service = Arc::clone(&self);
                    tokio::spawn(async move {
                        if let Err(err) = service.serve_inbound(stream).await {
                            tracing::debug!(%err, "gossip inbound connection ended");
                        }
                    });
                }
                Err(err) => {
                    tracing::warn!(%err, "gossip accept failed");
                }
            }
        }
    }

    /// An accepted connection: require `Hello` first (§ 8 posture,
    /// unknown names accepted — join bootstrap, § 21.5; a known name
    /// with a mismatched boot id logs and serves), then the shared
    /// read loop. Replies ride this connection's own queue.
    async fn serve_inbound(self: Arc<Self>, stream: Box<dyn PeerStream>) -> Result<()> {
        let (mut rd, mut wr) = tokio::io::split(stream);
        let mut buf: Vec<u8> = Vec::with_capacity(READ_CHUNK);
        let mut tmp = [0u8; READ_CHUNK];
        let (outbound, replies) = mpsc::channel::<Frame>(CONN_QUEUE);

        // First frame must be Hello; read it before the writer task
        // starts so no reply can precede it on the wire.
        let hello = 'hello: loop {
            if let Some(len) = frame_len(&buf, &self.frame_cfg)? {
                let bytes: Vec<u8> = buf.drain(..len).collect();
                break 'hello decode(&bytes)?;
            }
            let n = rd
                .read(&mut tmp)
                .await
                .map_err(|e| Error::Unreachable(format!("gossip read: {e}")))?;
            if n == 0 {
                return Err(Error::NotAccepted); // EOF before Hello
            }
            buf.extend_from_slice(&tmp[..n]);
        };
        match hello {
            Frame::Hello { node_name, boot_id } => self.log_hello(&node_name, &boot_id),
            other => {
                tracing::debug!(?other, "gossip inbound: first frame was not Hello");
                return Err(Error::NotAccepted);
            }
        }

        // Writer: the Ack/Answer/Pong frames this side produces.
        tokio::spawn(async move {
            write_loop(SocketAddr::from(([0, 0, 0, 0], 0)), &mut wr, replies).await;
        });

        let slot = ConnSlot {
            outbound,
            pending: Mutex::new(HashMap::new()),
            generation: 0,
        };
        loop {
            if let Some(len) = frame_len(&buf, &self.frame_cfg)? {
                let bytes: Vec<u8> = buf.drain(..len).collect();
                let frame = match decode(&bytes) {
                    Ok(f) => f,
                    Err(err) => {
                        tracing::debug!(%err, "gossip inbound: frame decode failed");
                        return Err(err);
                    }
                };
                if !self.dispatch(frame, &slot).await {
                    return Ok(());
                }
            } else {
                let n = rd
                    .read(&mut tmp)
                    .await
                    .map_err(|e| Error::Unreachable(format!("gossip read: {e}")))?;
                if n == 0 {
                    return Ok(());
                }
                buf.extend_from_slice(&tmp[..n]);
            }
        }
    }

    /// Handle one frame on `slot` (dialed or accepted). Returns false
    /// when the connection should close.
    async fn dispatch(&self, frame: Frame, slot: &ConnSlot) -> bool {
        match frame {
            Frame::Tell {
                msg_id,
                target,
                payload,
                ..
            } => {
                if target.as_bytes() == SWIM_TARGET {
                    // The swim loop is the only consumer; a closed or
                    // full channel means the node is shutting down or
                    // saturated — Nack and let foca retransmit.
                    match self.swim.send(SwimEvent::Payload(payload)).await {
                        Ok(()) => self.reply(slot, Frame::Ack { msg_id }),
                        Err(_) => {
                            self.reply(
                                slot,
                                Frame::Nack {
                                    msg_id,
                                    reason: NackReason::Busy,
                                    hint: None,
                                },
                            );
                        }
                    }
                } else {
                    self.reply(
                        slot,
                        Frame::Nack {
                            msg_id,
                            reason: NackReason::NotAccepted,
                            hint: None,
                        },
                    );
                }
                true
            }
            Frame::Ask {
                msg_id,
                from,
                target,
                payload,
            } => {
                if target.as_bytes() == STATE_TARGET {
                    let (hash, rows) = match read_state_exchange(&mut payload.as_slice()) {
                        Ok((their_hash, _)) => self.digest_response(their_hash),
                        Err(err) => {
                            tracing::debug!(%err, "gossip :state ask: malformed request");
                            (0, Vec::new())
                        }
                    };
                    let mut answer = Vec::new();
                    write_state_exchange(&mut answer, hash, &rows);
                    self.reply(
                        slot,
                        Frame::Answer {
                            msg_id,
                            from: TargetId::new(STATE_TARGET.to_vec()),
                            target: from,
                            status: AnswerStatus::Ok,
                            payload: answer,
                        },
                    );
                } else {
                    self.reply(
                        slot,
                        Frame::Nack {
                            msg_id,
                            reason: NackReason::NotAccepted,
                            hint: None,
                        },
                    );
                }
                true
            }
            Frame::Answer {
                msg_id,
                status,
                payload,
                ..
            } => {
                let reply = slot
                    .pending
                    .lock()
                    .expect("gossip pending lock")
                    .remove(&msg_id);
                if let Some(reply) = reply {
                    let outcome = match status {
                        AnswerStatus::Ok => read_state_exchange(&mut payload.as_slice()),
                        AnswerStatus::Error => Err(Error::Remote("gossip :state error".into())),
                    };
                    let _ = reply.send(outcome);
                }
                true
            }
            Frame::Ping => {
                self.reply(slot, Frame::Pong);
                true
            }
            Frame::Nack { msg_id, reason, .. } => {
                // A NACKed Tell/Ask: foca retransmits, anti-entropy
                // retries on the next tick — log and move on.
                tracing::debug!(msg_id, ?reason, "gossip frame nacked");
                true
            }
            // Hello mid-connection, Pong: nothing to do.
            _ => true,
        }
    }

    /// The `:state` answer: full table when the hashes differ, empty
    /// rows when they agree (the digest is all the peer needs then).
    fn digest_response(&self, their_hash: u64) -> (u64, Vec<WireLeaseRow>) {
        let now = tokio::time::Instant::now();
        let mut replica = self.replica.lock().expect("lease replica lock");
        let (our_hash, rows) = replica.digest(now);
        if our_hash == their_hash {
            (our_hash, Vec::new())
        } else {
            (our_hash, rows)
        }
    }

    fn reply(&self, slot: &ConnSlot, frame: Frame) {
        let _ = slot.outbound.try_send(frame);
    }

    fn log_hello(&self, name: &str, boot: &[u8; 16]) {
        if let Some(row) = self.shared.rows().into_iter().find(|m| m.node_id == name) {
            let theirs = uuid::Uuid::from_bytes(*boot).to_string();
            if row.boot_id != theirs {
                tracing::warn!(
                    node = %name, expected = %row.boot_id, hello = %theirs,
                    "gossip Hello boot id mismatches the view; serving anyway (§ 8 Q3)"
                );
            }
        }
    }
}

/// Drain a writer queue onto the socket until the queue closes.
async fn write_loop(
    to: SocketAddr,
    wr: &mut WriteHalf<impl PeerStream>,
    mut rx: mpsc::Receiver<Frame>,
) {
    while let Some(frame) = rx.recv().await {
        let mut out = Vec::new();
        encode(&frame, &mut out);
        if let Err(err) = wr.write_all(&out).await {
            tracing::debug!(%err, peer = %to, "gossip write failed; closing conn");
            break;
        }
    }
}

/// Framed read loop for dialed connections: fill, split frames,
/// dispatch; ends on EOF, decode failure, or service drop.
async fn read_loop(
    service: std::sync::Weak<GossipService>,
    to: SocketAddr,
    rd: &mut ReadHalf<impl PeerStream>,
    slot: &ConnSlot,
) {
    let mut buf: Vec<u8> = Vec::with_capacity(READ_CHUNK);
    let mut tmp = [0u8; READ_CHUNK];
    loop {
        let frame = match service.upgrade() {
            None => return,
            Some(service) => match frame_len(&buf, &service.frame_cfg) {
                Ok(Some(len)) => {
                    let bytes: Vec<u8> = buf.drain(..len).collect();
                    Some(decode(&bytes))
                }
                Ok(None) => None,
                Err(err) => {
                    tracing::debug!(%err, peer = %to, "gossip frame header invalid");
                    return;
                }
            },
        };
        if let Some(frame) = frame {
            match frame {
                Ok(frame) => {
                    let Some(service) = service.upgrade() else {
                        return;
                    };
                    if !service.dispatch(frame, slot).await {
                        return;
                    }
                }
                Err(err) => {
                    tracing::debug!(%err, peer = %to, "gossip frame decode failed");
                    return;
                }
            }
        } else {
            match rd.read(&mut tmp).await {
                Ok(0) => return,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(_) => return,
            }
        }
    }
}
