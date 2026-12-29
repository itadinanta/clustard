//! The SWIM engine: foca 2.0 (clustard ADR-0001) driven over the
//! gossip connections by a single-owner event-loop task (§ 21.2).
//!
//! foca owns no thread and no socket: the loop task owns the `Foca`
//! instance and feeds it one flattened event channel — fired timers
//! (the runtime maps `submit_after` onto `tokio::time::sleep`, so
//! timers are deterministic under `start_paused`), inbound gossip
//! payloads (the service forwards the `:swim` Tell bodies here), and
//! store commands (announce for the seed loop, broadcast for lease
//! mutations, leave/shutdown). Every handled event is followed by a
//! membership-projection rebuild from `Foca::iter_members` — the
//! notification callback cannot read the member map while foca holds
//! the runtime borrow, so notifications only set the joined/defunct
//! flags and journal the `topology:` transitions; the rebuild derives
//! the rows and emits the journal with the fresh total node count.
//!
//! The projection rule is § 21.2's one-row-per-name with one
//! deliberate refinement (recorded in DESIGN § 21.6): the row kept for
//! a name is the **greatest boot id**, not the most-recently-arrived —
//! arrival order is per-node and can diverge across the cluster, while
//! the byte order of UUIDv7 boot ids is cluster-consistent. A name
//! whose greatest-boot row is `Down` is absent from the projection
//! entirely (the incarnation that could refute is gone).

use std::{
    collections::HashMap,
    fmt,
    net::SocketAddr,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

use bytes::BufMut;
use foca::{
    Codec, Config as FocaConfig, Foca, Header, Identity, Member as FocaMember, Message,
    Notification, Runtime, State, Timer,
};
use rand::{SeedableRng as _, rngs::SmallRng};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{self, Instant},
};
use uuid::Uuid;

use crate::{
    core::{Error, NodeIdentity, ReplicatedConfig, Result},
    serialization::replicated::{read_blob16, read_socket, read_u8, write_socket},
    topology::{Member, replicated::state::LeaseReplica},
};

/// foca's cluster identity for a clustard node: the SWIM-visible pair
/// `(name, boot id)` plus both reachable addresses. foca 2.0 has no
/// per-member payload field, so the addresses ride **inside the
/// identity** — `Runtime::send_to` dials `gossip` from the peer's
/// identity directly (deviation from § 21.2's "payload" wording,
/// recorded in DESIGN § 21.6).
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct SwarmId {
    /// Node name (the placement key).
    pub(crate) name: Arc<str>,
    /// Incarnation (UUIDv7 — see [`NodeIdentity`] for why v7).
    pub(crate) boot: Uuid,
    /// Where the gossip plane reaches this node (its `gossip_addr`).
    pub(crate) gossip: SocketAddr,
    /// Where the fabric reaches this node (its advertise address); the
    /// membership projection row carries it.
    pub(crate) fabric: SocketAddr,
}

impl fmt::Debug for SwarmId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{:x}", self.name, self.boot)
    }
}

impl Identity for SwarmId {
    type Addr = SocketAddr;

    /// **No auto-rejoin**: a declared-Down incarnation does not mint a
    /// fresh identity in place — the process exits with
    /// [`Error::LeftCluster`] and the supervisor's restart re-joins
    /// with a genuinely new boot id (§ 21.5, clustard ADR-0001).
    fn renew(&self) -> Option<Self> {
        None
    }

    fn addr(&self) -> SocketAddr {
        self.gossip
    }

    /// Same gossip address, two identities: the greater boot id wins.
    /// Deterministic and cluster-consistent (v7 boot ids), which is
    /// what keeps a restarted incarnation from being locked out — or
    /// locking others out — at every peer (§ 21.6).
    fn win_addr_conflict(&self, adversary: &Self) -> bool {
        self.boot >= adversary.boot
    }
}

impl SwarmId {
    pub(crate) fn of(me: &NodeIdentity, gossip: SocketAddr, fabric: SocketAddr) -> Self {
        Self {
            name: Arc::from(me.node_id()),
            boot: me.boot_id(),
            gossip,
            fabric,
        }
    }

    /// A fabricated identity for a bare seed address (§ 21.5): the
    /// name and fabric address are placeholders — routing uses
    /// `gossip` alone, and the peer's `Feed` replaces the placeholders
    /// with the real member set.
    fn seed(addr: SocketAddr) -> Self {
        Self {
            name: Arc::from("seed"),
            boot: Uuid::nil(),
            gossip: addr,
            fabric: SocketAddr::from(([0, 0, 0, 0], 0)),
        }
    }
}

/// The fabricated seed identity for a bare `host:port` (§ 21.5).
pub(crate) fn seed_identity(addr: SocketAddr) -> SwarmId {
    SwarmId::seed(addr)
}

// ——— the foca codec (hand-rolled, no serde — ADR-0003 spirit) ———

/// foca wire message tags, one per [`Message`] variant. New variants
/// append; never renumber (same posture as the frame codec's types).
mod tag {
    pub(super) const PING: u8 = 0;
    pub(super) const ACK: u8 = 1;
    pub(super) const PING_REQ: u8 = 2;
    pub(super) const INDIRECT_PING: u8 = 3;
    pub(super) const INDIRECT_ACK: u8 = 4;
    pub(super) const FORWARDED_ACK: u8 = 5;
    pub(super) const ANNOUNCE: u8 = 6;
    pub(super) const FEED: u8 = 7;
    pub(super) const GOSSIP: u8 = 8;
    pub(super) const BROADCAST: u8 = 9;
    pub(super) const TURN_UNDEAD: u8 = 10;
}

/// The hand-rolled foca [`Codec`]: foca frames the packet itself
/// (header, then `u16` update count + members, then the broadcast
/// tail); the codec implements exactly the two items foca leaves to
/// us — the header and one member.
pub(crate) struct SwimCodec;

fn write_swarm_id(out: &mut Vec<u8>, id: &SwarmId) {
    let name_bytes = id.name.as_bytes();
    out.extend_from_slice(&(name_bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(name_bytes);
    out.extend_from_slice(id.boot.as_bytes());
    write_socket(out, &id.gossip);
    write_socket(out, &id.fabric);
}

fn read_swarm_id(buf: &mut &[u8]) -> Result<SwarmId> {
    let name = read_blob16(buf)?;
    let name = Arc::<str>::from(
        std::str::from_utf8(name)
            .map_err(|e| Error::Store(format!("swim wire: invalid utf-8 in node name: {e}")))?,
    );
    let boot: [u8; 16] = take(buf, 16)?.try_into().expect("16 bytes");
    Ok(SwarmId {
        name,
        boot: Uuid::from_bytes(boot),
        gossip: read_socket(buf)?,
        fabric: read_socket(buf)?,
    })
}

fn take<'a>(buf: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if buf.len() < n {
        return Err(Error::Store("swim wire: truncated structure".into()));
    }
    let (head, tail) = buf.split_at(n);
    *buf = tail;
    Ok(head)
}

fn write_message(out: &mut Vec<u8>, msg: &Message<SwarmId>) {
    match msg {
        Message::Ping(p) => {
            out.push(tag::PING);
            out.push(*p);
        }
        Message::Ack(p) => {
            out.push(tag::ACK);
            out.push(*p);
        }
        Message::PingReq {
            target,
            probe_number,
        } => {
            out.push(tag::PING_REQ);
            write_swarm_id(out, target);
            out.push(*probe_number);
        }
        Message::IndirectPing {
            origin,
            probe_number,
        } => {
            out.push(tag::INDIRECT_PING);
            write_swarm_id(out, origin);
            out.push(*probe_number);
        }
        Message::IndirectAck {
            target,
            probe_number,
        } => {
            out.push(tag::INDIRECT_ACK);
            write_swarm_id(out, target);
            out.push(*probe_number);
        }
        Message::ForwardedAck {
            origin,
            probe_number,
        } => {
            out.push(tag::FORWARDED_ACK);
            write_swarm_id(out, origin);
            out.push(*probe_number);
        }
        Message::Announce => out.push(tag::ANNOUNCE),
        Message::Feed => out.push(tag::FEED),
        Message::Gossip => out.push(tag::GOSSIP),
        Message::Broadcast => out.push(tag::BROADCAST),
        Message::TurnUndead => out.push(tag::TURN_UNDEAD),
    }
}

/// Reads the message tail; `buf` must be positioned at the tag byte.
fn read_message(buf: &mut &[u8]) -> Result<Message<SwarmId>> {
    let t = read_u8(buf)?;
    let probe = |buf: &mut &[u8]| -> Result<u8> {
        if buf.is_empty() {
            return Err(Error::Store("swim wire: truncated probe number".into()));
        }
        let p = buf[0];
        *buf = &buf[1..];
        Ok(p)
    };
    Ok(match t {
        tag::PING => Message::Ping(probe(buf)?),
        tag::ACK => Message::Ack(probe(buf)?),
        tag::PING_REQ => Message::PingReq {
            target: read_swarm_id(buf)?,
            probe_number: probe(buf)?,
        },
        tag::INDIRECT_PING => Message::IndirectPing {
            origin: read_swarm_id(buf)?,
            probe_number: probe(buf)?,
        },
        tag::INDIRECT_ACK => Message::IndirectAck {
            target: read_swarm_id(buf)?,
            probe_number: probe(buf)?,
        },
        tag::FORWARDED_ACK => Message::ForwardedAck {
            origin: read_swarm_id(buf)?,
            probe_number: probe(buf)?,
        },
        tag::ANNOUNCE => Message::Announce,
        tag::FEED => Message::Feed,
        tag::GOSSIP => Message::Gossip,
        tag::BROADCAST => Message::Broadcast,
        tag::TURN_UNDEAD => Message::TurnUndead,
        other => {
            return Err(Error::Store(format!(
                "swim wire: unknown message tag {other}"
            )));
        }
    })
}

fn encode_state(state: State) -> u8 {
    match state {
        State::Alive => 0,
        State::Suspect => 1,
        State::Down => 2,
    }
}

fn decode_state(v: u8) -> Result<State> {
    match v {
        0 => Ok(State::Alive),
        1 => Ok(State::Suspect),
        2 => Ok(State::Down),
        other => Err(Error::Store(format!(
            "swim wire: unknown member state {other}"
        ))),
    }
}

impl Codec<SwarmId> for SwimCodec {
    type Error = Error;

    fn encode_header(
        &mut self,
        header: &Header<SwarmId>,
        mut buf: impl BufMut,
    ) -> std::result::Result<(), Self::Error> {
        // Encode to a temp buffer then splice: the item writers are
        // shared and write plain Vec<u8>.
        let mut out = Vec::with_capacity(160);
        write_swarm_id(&mut out, &header.src);
        out.extend_from_slice(&header.src_incarnation.to_be_bytes());
        write_swarm_id(&mut out, &header.dst);
        write_message(&mut out, &header.message);
        buf.put_slice(&out);
        Ok(())
    }

    fn decode_header(&mut self, buf: impl bytes::Buf) -> Result<Header<SwarmId>> {
        let mut buf = buf;
        let all = buf.chunk();
        let mut cur = all;
        let src = read_swarm_id(&mut cur)?;
        let src_incarnation = u16::from_be_bytes(take(&mut cur, 2)?.try_into().expect("2 bytes"));
        let dst = read_swarm_id(&mut cur)?;
        let message = read_message(&mut cur)?;
        let consumed = all.len() - cur.len();
        buf.advance(consumed);
        Ok(Header {
            src,
            src_incarnation,
            dst,
            message,
        })
    }

    fn encode_member(
        &mut self,
        member: &FocaMember<SwarmId>,
        mut buf: impl BufMut,
    ) -> std::result::Result<(), Self::Error> {
        let mut out = Vec::with_capacity(96);
        write_swarm_id(&mut out, member.id());
        out.extend_from_slice(&member.incarnation().to_be_bytes());
        out.push(encode_state(member.state()));
        buf.put_slice(&out);
        Ok(())
    }

    fn decode_member(&mut self, buf: impl bytes::Buf) -> Result<FocaMember<SwarmId>> {
        let mut buf = buf;
        let all = buf.chunk();
        let mut cur = all;
        let id = read_swarm_id(&mut cur)?;
        let incarnation = u16::from_be_bytes(take(&mut cur, 2)?.try_into().expect("2 bytes"));
        let state = decode_state(read_u8(&mut cur)?)?;
        let consumed = all.len() - cur.len();
        buf.advance(consumed);
        Ok(FocaMember::new(id, incarnation, state))
    }
}

// ——— the shared swim state (projection + flags) ———

/// Swim-loop-owned state, shared with the store, the gossip service
/// and the seed loop.
pub(crate) struct SwimShared {
    /// This node's identity, set once at boot — the projection's
    /// self-row and the seed loop's self-filter reference.
    self_id: OnceLock<SwarmId>,
    /// The membership projection: one row per live member name (the
    /// greatest-boot row, `Down` excluded), sorted as `Member::cmp`
    /// (the content-hash input order), with each row's gossip address
    /// for the anti-entropy peer pick.
    rows: Mutex<Vec<(Member, SocketAddr)>>,
    /// We are known by at least one active member (foca `Active`).
    joined: AtomicBool,
    /// The gossip layer declared us Down and we removed ourselves
    /// (foca `Defunct`) — every store operation fails fast (§ 21.5).
    left: AtomicBool,
    /// We asked to leave (`leave()`/`Drop` sent the event): foca's
    /// `leave_cluster` ends in `Defunct` too, so the notification
    /// alone can't tell self-removal from being declared Down.
    leaving: AtomicBool,
    /// Joined-state watch for the seed loop (suspend after join,
    /// resume on isolation).
    joined_tx: watch::Sender<bool>,
}

impl SwimShared {
    pub(crate) fn new() -> Arc<Self> {
        let (joined_tx, _) = watch::channel(false);
        Arc::new(Self {
            self_id: OnceLock::new(),
            rows: Mutex::new(Vec::new()),
            joined: AtomicBool::new(false),
            left: AtomicBool::new(false),
            leaving: AtomicBool::new(false),
            joined_tx,
        })
    }

    /// Install the boot identity (once) and seed the projection with
    /// self — the alone view before any conversation happens (not a
    /// mode: the join loop keeps polling, § 21.5).
    pub(crate) fn set_self(&self, id: SwarmId) {
        let row = member_row(&id);
        *self.rows.lock().expect("swim rows lock") = vec![(row, id.gossip)];
        let _ = self.self_id.set(id);
    }

    pub(crate) fn self_gossip(&self) -> Option<SocketAddr> {
        self.self_id.get().map(|id| id.gossip)
    }

    fn publish(&self, rows: Vec<(Member, SocketAddr)>) {
        *self.rows.lock().expect("swim rows lock") = rows;
    }

    /// The current projection rows, sorted (the poll loop re-sorts and
    /// content-hashes them; sorted input keeps the hash cheap).
    pub(crate) fn rows(&self) -> Vec<Member> {
        self.rows
            .lock()
            .expect("swim rows lock")
            .iter()
            .map(|(m, _)| m.clone())
            .collect()
    }

    /// Live gossip addresses to anti-entropy against (self excluded).
    pub(crate) fn anti_entropy_peers(&self) -> Vec<SocketAddr> {
        let self_gossip = self.self_gossip();
        self.rows
            .lock()
            .expect("swim rows lock")
            .iter()
            .map(|(_, g)| *g)
            .filter(|g| Some(*g) != self_gossip)
            .collect()
    }

    pub(crate) fn is_joined(&self) -> bool {
        self.joined.load(Ordering::SeqCst)
    }

    pub(crate) fn is_left(&self) -> bool {
        self.left.load(Ordering::SeqCst)
    }

    /// Mark this node as gone; returns whether this call was the
    /// first flip (foca can deliver `Defunct` more than once).
    pub(crate) fn set_left(&self) -> bool {
        !self.left.swap(true, Ordering::SeqCst)
    }

    pub(crate) fn set_leaving(&self) {
        self.leaving.store(true, Ordering::SeqCst);
    }

    pub(crate) fn is_leaving(&self) -> bool {
        self.leaving.load(Ordering::SeqCst)
    }

    /// Watch the joined flag (true = member of a running cluster).
    pub(crate) fn watch_joined(&self) -> watch::Receiver<bool> {
        self.joined_tx.subscribe()
    }

    /// Flip the joined flag + watch (called by the swim loop on foca
    /// `Active`/`Idle`); returns whether this call flipped the flag.
    /// The INFO journalling of the transition is loop-side — it needs
    /// the fresh total node count from the next projection rebuild.
    fn set_joined(&self, joined: bool) -> bool {
        let flipped = self.joined.swap(joined, Ordering::SeqCst) != joined;
        self.joined_tx.send_replace(joined);
        flipped
    }
}

/// The membership-projection row for a swarm identity.
fn member_row(id: &SwarmId) -> Member {
    Member {
        node_id: id.name.to_string(),
        boot_id: id.boot.to_string(),
        address: id.fabric.to_string(),
    }
}

// ——— the lease broadcast handler (foca custom broadcast) ———

/// Lease rows ride foca's broadcast dissemination (§ 21.4). The key is
/// `(target, epoch)`: a fresher-or-equal epoch for the same target
/// replaces the pending broadcast (a renew re-broadcasts the same
/// epoch with a later deadline; a takeover bumps).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LeaseKey {
    target: Vec<u8>,
    epoch: crate::mapping::Epoch,
}

impl foca::Invalidates for LeaseKey {
    fn invalidates(&self, other: &Self) -> bool {
        self.target == other.target && self.epoch >= other.epoch
    }
}

/// Merges received lease rows into the shared replica and
/// re-disseminates exactly the ones that changed anything.
pub(crate) struct LeaseBroadcast {
    pub(crate) replica: Arc<Mutex<LeaseReplica>>,
}

impl foca::BroadcastHandler<SwarmId> for LeaseBroadcast {
    type Key = LeaseKey;
    type Error = Error;

    fn receive_item(
        &mut self,
        data: &[u8],
        sender: Option<&SwarmId>,
    ) -> std::result::Result<Option<Self::Key>, Self::Error> {
        let row = crate::topology::replicated::state::decode_row(data)?;
        let key = LeaseKey {
            target: row.target.clone(),
            epoch: row.epoch,
        };
        let fresh = {
            let mut replica = self.replica.lock().expect("lease replica lock");
            let changed = replica.merge(&row, Instant::now());
            match sender {
                // Our own `add_broadcast`: always disseminate (the
                // store op already applied the row; the merge above was
                // the idempotent no-op check).
                None => true,
                // A peer's copy: disseminate only what actually changed
                // our replica — else the broadcast never converges.
                Some(_) => changed,
            }
        };
        Ok(fresh.then_some(key))
    }
}

// ——— the swim event loop ———

/// Graceful-leave flush window: how long the swim loop waits after
/// `leave_cluster` before acking, so the per-send tasks writing the
/// Down broadcast reach the gossip sockets before the caller tears the
/// runtime down. Loopback writes are sub-millisecond; the window covers
/// dial + task scheduling, not the network.
const LEAVE_FLUSH: std::time::Duration = std::time::Duration::from_millis(250);

/// How long [`ReplicatedStore::leave`](super::ReplicatedStore) waits
/// for the flush ack: the window above plus generous scheduling slack
/// (exceeding it is benign — leave still returns `Ok`).
pub(crate) const LEAVE_ACK_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

/// Events into the loop's single owner (foca is not reentrant):
/// timers, inbound payloads, and the store/seed-loop commands.
#[derive(Debug)]
pub(crate) enum SwimEvent {
    /// A foca timer fired.
    Timer(Timer<SwarmId>),
    /// An inbound gossip payload (the `:swim` Tell body).
    Payload(Vec<u8>),
    /// Announce to a (seed) identity — the join request (§ 21.5).
    Announce(SwarmId),
    /// A locally mutated lease row, pre-encoded, for dissemination.
    Broadcast(Vec<u8>),
    /// Graceful leave: announce Down. The ack fires after the engine
    /// handed the Down broadcast (and everything still queued) to the
    /// gossip connections, so a caller that exits right after `leave`
    /// does not kill the flush mid-write; peers then learn the
    /// departure immediately instead of through the suspicion window.
    Leave(oneshot::Sender<()>),
    /// The store is going away: stop the engine (after `Leave` had
    /// its chance, if it was sent).
    Shutdown,
}

/// The gossip send closure: foca's `Runtime::send_to` bridge into the
/// connection pool (the per-send spawn lives service-side; the
/// signature is sync because foca must never block).
type SendFn = Box<dyn Fn(SwarmId, &[u8]) + Send>;

/// A `topology:` transition noticed by the notification callback. The
/// callback cannot read the member map while foca holds the runtime
/// borrow, so it only journals the event; the loop emits the line
/// after the next projection rebuild, with the fresh total node count.
enum TopoEvent {
    /// foca `Active`: known by at least one live member.
    Joined,
    /// foca `Idle`: everyone we knew is gone; seed discovery resumes.
    Isolated,
    /// Our own `leave_cluster` completed.
    Left,
    /// The cluster declared us Down; the node removes itself.
    DeclaredDown,
}

impl TopoEvent {
    fn message(&self) -> &'static str {
        match self {
            Self::Joined => "topology: joined the cluster (gossip)",
            Self::Isolated => "topology: no live peers remain; resuming seed discovery (§ 21.5)",
            Self::Left => "topology: left the cluster (graceful leave completed)",
            Self::DeclaredDown => {
                "topology: this node was declared Down by the cluster; \
                 removing itself (fail fast, supervisor restarts)"
            }
        }
    }
}

/// The foca runtime: sends go to the gossip pool, timers become tokio
/// sleeps (fake-clock-friendly), notifications set the flags the
/// rebuild step turns into projections.
struct SwimRuntime {
    send: SendFn,
    events: mpsc::Sender<SwimEvent>,
    shared: Arc<SwimShared>,
    /// `topology:` transitions noticed since the last rebuild, emitted
    /// by the loop with the fresh total node count.
    journal: Vec<TopoEvent>,
}

impl Runtime<SwarmId> for SwimRuntime {
    fn notify(&mut self, notification: Notification<'_, SwarmId>) {
        match notification {
            Notification::Active => {
                if self.shared.set_joined(true) {
                    self.journal.push(TopoEvent::Joined);
                }
            }
            Notification::Idle => {
                // Everyone we knew is gone: keep the self row, drop
                // the joined claim; the seed loop wakes and re-resolves
                // (headless-Service replacement, § 21.5).
                if self.shared.set_joined(false) {
                    self.journal.push(TopoEvent::Isolated);
                }
            }
            Notification::Defunct => match (self.shared.set_left(), self.shared.is_leaving()) {
                // foca may deliver `Defunct` repeatedly; journal once.
                (true, true) => self.journal.push(TopoEvent::Left),
                (true, false) => self.journal.push(TopoEvent::DeclaredDown),
                (false, _) => {}
            },
            // MemberUp/MemberDown/Rename/Rejoin: the projection is
            // rebuilt from the member map after every loop event.
            _ => {}
        }
    }

    fn send_to(&mut self, to: SwarmId, data: &[u8]) {
        (self.send)(to, data);
    }

    fn submit_after(&mut self, event: Timer<SwarmId>, after: std::time::Duration) {
        let events = self.events.clone();
        tokio::spawn(async move {
            time::sleep(after).await;
            // A closed channel means the swim loop (and the node) is
            // gone; the timer is moot.
            let _ = events.send(SwimEvent::Timer(event)).await;
        });
    }
}

/// Map [`ReplicatedConfig`] onto foca's `Config`.
pub(crate) fn foca_config(cfg: &ReplicatedConfig) -> FocaConfig {
    // probe_rtt must be strictly inside the probe period; a third of
    // it leaves the indirect cycle room within the period (foca's own
    // guidance is probe_rtt * 3 ≤ probe_period).
    let probe_rtt = (cfg.swim_interval / 3).max(std::time::Duration::from_millis(1));
    FocaConfig {
        probe_period: cfg.swim_interval,
        probe_rtt,
        num_indirect_probes: std::num::NonZeroUsize::new(cfg.swim_indirect_probes.max(1))
            .expect("≥ 1"),
        max_transmissions: std::num::NonZeroU8::new(10).expect("10"),
        suspect_to_down_after: cfg.swim_suspicion_timeout,
        // Remember Down identities forever: the projection excludes
        // them anyway, and memory is bounded by addresses seen (foca's
        // own recommendation for the renew-less case).
        remove_down_after: None,
        // TCP carrier: roomy packets (member-list feeds for a few
        // hundred nodes fit; a feed that doesn't is truncated by foca
        // and continues on the next conversation).
        max_packet_size: std::num::NonZeroUsize::new(256 * 1024).expect("256 KiB"),
        notify_down_members: false,
        // Join retries are the seed loop's job (it re-resolves seed
        // names, which foca cannot do); periodic announce would only
        // re-try addresses we already have.
        periodic_announce: None,
        periodic_announce_to_down_members: None,
        periodic_gossip: None,
    }
}

/// The concrete foca instance type owned by the swim loop.
type SwimFoca = Foca<SwarmId, SwimCodec, SmallRng, LeaseBroadcast>;

/// Drive the swim loop on the given event channel. The store keeps
/// its own `events_tx` clone (sending `Payload`/`Broadcast`/`Leave`);
/// the loop holds one for its timers and exits on `Shutdown` (or when
/// every sender drops).
pub(crate) fn spawn_swim_loop(
    self_id: SwarmId,
    cfg: &ReplicatedConfig,
    replica: Arc<Mutex<LeaseReplica>>,
    shared: Arc<SwimShared>,
    send: impl Fn(SwarmId, &[u8]) + Send + Sync + 'static,
    events_tx: mpsc::Sender<SwimEvent>,
    mut events_rx: mpsc::Receiver<SwimEvent>,
) {
    let foca_cfg = foca_config(cfg);
    let rng = SmallRng::from_rng(&mut rand::rng());

    tokio::spawn(async move {
        let mut foca = SwimFoca::with_custom_broadcast(
            self_id.clone(),
            foca_cfg,
            rng,
            SwimCodec,
            LeaseBroadcast {
                replica: Arc::clone(&replica),
            },
        );
        let mut runtime = SwimRuntime {
            send: Box::new(send),
            events: events_tx.clone(),
            shared: Arc::clone(&shared),
            journal: Vec::new(),
        };
        // foca needs to hear from us at least once to start probing.
        rebuild_projection(&foca, &shared, &self_id);
        while let Some(event) = events_rx.recv().await {
            match event {
                SwimEvent::Shutdown => break,
                SwimEvent::Leave(ack) => {
                    if let Err(err) = foca.leave_cluster(&mut runtime) {
                        tracing::debug!(%err, "leave announce failed");
                    }
                    let members_count = rebuild_projection(&foca, &shared, &self_id);
                    flush_journal(&mut runtime, members_count);
                    // Flush window: `leave_cluster` handed the Down
                    // broadcast (and any still-pending lease-row
                    // broadcasts) to per-send tasks writing to the
                    // gossip sockets; give them the runtime's
                    // scheduling share before the caller drops the
                    // process. Best-effort — peers hold the
                    // suspicion-window fallback regardless.
                    time::sleep(LEAVE_FLUSH).await;
                    let _ = ack.send(());
                }
                event => {
                    handle_event(&mut foca, &mut runtime, event);
                    let members_count = rebuild_projection(&foca, &shared, &self_id);
                    flush_journal(&mut runtime, members_count);
                }
            }
        }
        tracing::debug!("swim loop exited");
    });
}

fn handle_event(foca: &mut SwimFoca, runtime: &mut SwimRuntime, event: SwimEvent) {
    match event {
        SwimEvent::Timer(timer) => {
            if let Err(err) = foca.handle_timer(timer, &mut *runtime) {
                tracing::debug!(%err, "foca timer handling failed");
            }
        }
        SwimEvent::Payload(payload) => {
            if let Err(err) = foca.handle_data(&payload, &mut *runtime) {
                tracing::debug!(%err, "foca rejected inbound gossip payload");
            }
        }
        SwimEvent::Announce(id) => {
            if let Err(err) = foca.announce(id, &mut *runtime) {
                tracing::debug!(%err, "announce failed");
            }
        }
        SwimEvent::Broadcast(data) => {
            if let Err(err) = foca.add_broadcast(&data) {
                tracing::debug!(%err, "lease broadcast rejected by foca");
            }
        }
        SwimEvent::Leave(_) => unreachable!("handled in the loop (needs the ack + sleep)"),
        SwimEvent::Shutdown => unreachable!("handled by the loop"),
    }
}

/// Rebuild the projection from foca's member map after every handled
/// event (§ 21.2 refined): group by name, keep the greatest boot id,
/// drop names whose row is `Down`, always include self, sort by
/// `Member::cmp` for the content-hash input order. Returns the total
/// node count of the projection (self included) for the `topology:`
/// journalling.
fn rebuild_projection(foca: &SwimFoca, shared: &SwimShared, self_id: &SwarmId) -> usize {
    let mut best: HashMap<&str, &FocaMember<SwarmId>> = HashMap::new();
    for member in foca.iter_members() {
        let name: &str = &member.id().name;
        match best.get(name) {
            Some(incumbent) if member.id().boot <= incumbent.id().boot => {}
            _ => {
                best.insert(name, member);
            }
        }
    }
    let mut rows: Vec<(Member, SocketAddr)> = best
        .values()
        .filter(|m| m.state() != State::Down)
        .map(|m| (member_row(m.id()), m.id().gossip))
        .collect();
    // Self is always live in our own projection — foca may hold self
    // as Suspect or have replaced the row under an addr conflict;
    // § 21.2 treats Alive ∪ Suspect as live, and self is self.
    if !rows.iter().any(|(_, g)| *g == self_id.gossip) {
        rows.push((member_row(self_id), self_id.gossip));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    let members_count = rows.len();
    shared.publish(rows);
    members_count
}

/// Emit the `topology:` lines journalled by the notification callback
/// during the event that produced the just-published projection, each
/// carrying the total node count seen from it (self included). A
/// declared-Down stays at ERROR; the rest are INFO.
fn flush_journal(runtime: &mut SwimRuntime, members_count: usize) {
    for event in runtime.journal.drain(..) {
        let msg = event.message();
        match event {
            TopoEvent::DeclaredDown => tracing::error!(members_count, "{msg}"),
            _ => tracing::info!(members_count, "{msg}"),
        }
    }
}
