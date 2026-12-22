//! Per-peer connection plumbing (DESIGN § 8): [`PeerConn`] — one live
//! connection with its reader/writer task pair and bounded outbound
//! queue — and [`PeerPool`], one conn per live member, dialed lazily by
//! the side with traffic, closed on view change (R-TRN-2, R-MEM-6).
//!
//! Per connection: a reader task (decode → dispatch), a writer task
//! draining a bounded `mpsc` queue (`peer_queue_frames`, backpressure
//! per R-TRN-2/R-MSG-8), reconnect with exponential backoff + jitter,
//! idle `Ping`/`Pong` keepalive (interval ≤ poll interval).

#![allow(dead_code)] // scaffold: fabric internals gain users with the Stage 2 bodies.

use tokio::{net::TcpStream, sync::mpsc, task::JoinHandle};

use crate::{core::Result, serialization::Frame, topology::Member};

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
