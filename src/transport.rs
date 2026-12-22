//! Message transport: per-peer persistent connections and the
//! **establishment seam** (DESIGN § 8, `[proposed]`, R-TRN-2/3,
//! R-TRN-6/7). Crate-internal: the client and the node dispatch through
//! it; callers never see connections.
//!
//! One persistent connection per peer pair, dialed lazily by the side
//! with traffic (either direction carries routed frames). Per
//! connection: a reader task (decode → dispatch), a writer task draining
//! a bounded `mpsc` queue (`peer_queue_frames`, backpressure per
//! R-TRN-2/R-MSG-8), reconnect with exponential backoff + jitter, idle
//! `Ping`/`Pong` keepalive. On view change the poll loop closes
//! connections to departed members (R-MEM-6).
//!
//! **Establishment seam** (R-TRN-6/7): [`Transport`] is the boundary
//! between "obtain a byte stream to/from peer X" and everything above it
//! (handshake, reader/writer tasks, dispatch). v1 implements it with
//! plain TCP; the seam keeps TLS/mTLS (a certificate naming the node
//! cross-checked against the membership row — never replacing the
//! `Hello` handshake) and alternative carriers (WebSocket tunnel, raw
//! HTTP) open without touching delivery semantics.

#![allow(dead_code)] // scaffold: fabric internals gain users with the Stage 2 bodies.

use async_trait::async_trait;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::mpsc,
    task::JoinHandle,
};

use crate::{error::Result, proto::Frame, store::Member};

/// A bidirectional byte stream the fabric can run the frame codec on
/// (carrier-agnostic, R-TRN-6). Blanket-implemented; v1's carrier is
/// `TcpStream`, future carriers are TLS streams or WebSocket tunnels.
pub(crate) trait PeerStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> PeerStream for T {}

/// The establishment seam (R-TRN-6/7): dial a peer, accept inbound peer
/// streams. Implementations: [`TcpTransport`] (v1); TLS/alternative
/// carriers later, without touching anything above this trait.
#[async_trait]
pub(crate) trait Transport: Send + Sync + 'static {
    /// Open a byte stream to a member's advertise address (`host:port`,
    /// connect timeout per config; R-TRN-2).
    async fn dial(&self, address: &str) -> Result<Box<dyn PeerStream>>;

    /// The next inbound peer stream, if the node serves a listener at all
    /// (with the stub store a node may run without one, R-SNG-2).
    async fn accept(&self) -> Result<Box<dyn PeerStream>>;
}

/// v1's plain-TCP [`Transport`] (plaintext inside the trusted network;
/// TLS is a seam swap, Q5/R-TRN-7).
pub(crate) struct TcpTransport {
    /// Bound listen address (`host:port` from the node's `advertise_addr`).
    listener: tokio::net::TcpListener,
}

impl TcpTransport {
    /// Bind the peer listener (`addr` = the node's `advertise_addr`).
    pub(crate) async fn bind(addr: &str) -> Result<Self> {
        let _ = addr;
        todo!() // Stage 2: TcpListener::bind.
    }
}

#[async_trait]
impl Transport for TcpTransport {
    async fn dial(&self, address: &str) -> Result<Box<dyn PeerStream>> {
        let _ = address;
        // Stage 2: `TcpStream::connect` with `connect_timeout`, wrapped.
        todo!()
    }

    async fn accept(&self) -> Result<Box<dyn PeerStream>> {
        // Stage 2: `self.listener.accept()`, boxed as `TcpStream`.
        todo!()
    }
}

/// A live peer connection: the writer task's queue handle plus the
/// reader/writer task pair. Created after the `Hello` handshake validated
/// the peer (R-TRN-3: `(name, boot_id)` compared against the view;
/// strict rejection is `Config::strict_handshake`, Q3).
pub(crate) struct PeerConn {
    /// The peer's node name (its view row's `node_id`).
    pub(crate) node_name: String,
    /// Queue of frames awaiting write; bounded by `peer_queue_frames`
    /// (a full queue is backpressure on our side, R-MSG-8).
    outbound: mpsc::Sender<Frame>,
    /// Reader + writer tasks (join handles kept for shutdown/drain).
    _tasks: (JoinHandle<()>, JoinHandle<()>),
}

impl PeerConn {
    /// Spawn the reader/writer tasks over an established `stream` and
    /// perform/validate the handshake, dispatching decoded frames to
    /// `sink` (the node's receive-path router, DESIGN § 7 receive).
    pub(crate) fn spawn(
        stream: TcpStream,
        peer: &Member,
        sink: tokio::sync::mpsc::Sender<Frame>,
    ) -> Self {
        let _ = (stream, peer, sink);
        todo!() // Stage 2: Hello first; framed-before-Hello → drop (§ 7).
    }

    /// Queue `frame` for the peer; `Busy`/backpressure surfaces when the
    /// bounded queue is full and the write budget is exhausted.
    pub(crate) async fn send(&self, frame: Frame) -> Result<()> {
        let _ = frame;
        todo!()
    }
}

/// The peer connection pool: one [`PeerConn`] per live member, keyed by
/// node name; dialed lazily, closed on view change (R-TRN-2, R-MEM-6).
pub(crate) struct PeerPool {
    conns: std::sync::Mutex<std::collections::HashMap<String, PeerConn>>,
}

impl PeerPool {
    /// The connection to `member`, dialing (once) if absent.
    pub(crate) async fn for_member(&self, member: &Member) -> Result<std::sync::Arc<PeerConn>> {
        let _ = member;
        todo!()
    }

    /// Drop the connection to a departed member (poll loop, post-view
    /// swap).
    pub(crate) fn close(&self, node_name: &str) {
        let _ = node_name;
        todo!()
    }
}
