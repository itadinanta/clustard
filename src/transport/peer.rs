//! The **establishment seam** (DESIGN § 8, `[proposed]`, R-TRN-6/7): the
//! boundary between "obtain a byte stream to/from peer X" and everything
//! above it (handshake, reader/writer tasks, dispatch). v1 implements it
//! with plain TCP; the seam keeps TLS/mTLS (a certificate naming the node
//! cross-checked against the membership row — never replacing the `Hello`
//! handshake) and alternative carriers (WebSocket tunnel, raw HTTP) open
//! without touching delivery semantics.

#![allow(dead_code)] // scaffold: fabric internals gain users with the Stage 2 bodies.

use async_trait::async_trait;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::core::Result;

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
