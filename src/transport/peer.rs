//! The **establishment seam** (DESIGN § 8, `[proposed]`, R-TRN-6/7): the
//! boundary between "obtain a byte stream to/from peer X" and everything
//! above it (handshake, reader/writer tasks, dispatch). v1 implements it
//! with plain TCP; the seam keeps TLS/mTLS (a certificate naming the node
//! cross-checked against the membership row — never replacing the `Hello`
//! handshake) and alternative carriers (WebSocket tunnel, raw HTTP) open
//! without touching delivery semantics.

use async_trait::async_trait;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::core::{Error, Result};

/// A bidirectional byte stream the fabric can run the frame codec on
/// (carrier-agnostic, R-TRN-6). Blanket-implemented; v1's carriers are
/// `TcpStream` and the loopback duplex halves.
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
    /// Dial budget (`Config::connect_timeout`).
    connect_timeout: std::time::Duration,
}

impl TcpTransport {
    /// Bind the peer listener (`addr` = the node's `advertise_addr`) with
    /// the config's dial budget.
    pub(crate) async fn bind(addr: &str, connect_timeout: std::time::Duration) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| Error::Unreachable(format!("bind {addr}: {e}")))?;
        Ok(Self {
            listener,
            connect_timeout,
        })
    }

    /// The actual bound address (differs from the request under
    /// `:0`), the value to stamp into the membership row.
    pub(crate) fn local_addr(&self) -> Result<String> {
        self.listener
            .local_addr()
            .map(|a| a.to_string())
            .map_err(|e| Error::Unreachable(format!("local_addr: {e}")))
    }
}

#[async_trait]
impl Transport for TcpTransport {
    async fn dial(&self, address: &str) -> Result<Box<dyn PeerStream>> {
        let stream = tokio::time::timeout(
            self.connect_timeout,
            tokio::net::TcpStream::connect(address),
        )
        .await
        .map_err(|_| Error::Unreachable(format!("connect {address}: timed out")))?
        .map_err(|e| Error::Unreachable(format!("connect {address}: {e}")))?;
        Ok(Box::new(stream))
    }

    async fn accept(&self) -> Result<Box<dyn PeerStream>> {
        let (stream, _peer) = self
            .listener
            .accept()
            .await
            .map_err(|e| Error::Unreachable(format!("accept: {e}")))?;
        Ok(Box::new(stream))
    }
}

/// The single-node [`Transport`] carrier (examples/benchmark spike, R-SNG-2):
/// `dial` returns one end of a `tokio::io::duplex` pair and hands the
/// other end to this transport's own accept queue, so a node dialing
/// itself runs the **full** frame path — handshake, codec, bounded
/// writer queue, reader, ownership check — in process, with no socket
/// and no listener dependency beyond the queue itself (R-SNG-2).
///
/// Single-node by construction: the address argument is ignored, there
/// is exactly one accept queue (this node's). Multi-process-on-one-host
/// deployments use [`TcpTransport`].
pub(crate) struct LoopbackTransport {
    /// The node's accept queue: `dial` pushes the peer half here. A
    /// closed send means the accept loop dropped the receiver
    /// (shutdown).
    inbound: tokio::sync::Mutex<tokio::sync::mpsc::Sender<Box<dyn PeerStream>>>,
    /// The queue's receiving end, behind a `tokio` mutex so `accept` can
    /// hold the borrow across `recv` (a `std` guard is not `Send`).
    queue: tokio::sync::Mutex<tokio::sync::mpsc::Receiver<Box<dyn PeerStream>>>,
}

impl LoopbackTransport {
    /// Carrier with a fresh accept queue (dial concurrency is tiny —
    /// one conn per peer, lazy — the depth only buffers a racing redial
    /// during reconnects).
    pub(crate) fn new() -> Self {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        Self {
            inbound: tokio::sync::Mutex::new(tx),
            queue: tokio::sync::Mutex::new(rx),
        }
    }
}

#[async_trait]
impl Transport for LoopbackTransport {
    async fn dial(&self, _address: &str) -> Result<Box<dyn PeerStream>> {
        // Per-stream buffer ceiling; frame sizes are capped by config far
        // below this and the bounded writer queue throttles first.
        let (mine, theirs) = tokio::io::duplex(64 * 1024);
        let inbound = self.inbound.lock().await;
        inbound
            .send(Box::new(theirs))
            .await
            .map_err(|_| Error::Shutdown)?; // accept loop stopped
        Ok(Box::new(mine))
    }

    async fn accept(&self) -> Result<Box<dyn PeerStream>> {
        let mut rx = self.queue.lock().await;
        rx.recv().await.ok_or(Error::Shutdown) // all senders dropped
    }
}
