//! Message transport: per-peer persistent connections and the
//! **establishment seam** that keeps TLS/mTLS and alternative carriers
//! open (DESIGN § 8, R-TRN-2/3/6/7). Crate-internal: [`node`](crate::ClusterNode)
//! and [`Client`](crate::Client) dispatch through it; callers never see
//! connections.

mod connection;
mod peer;

// Stage 2 re-adds `PeerConn`, `PeerStream` and `TcpTransport` here once
// the node binds a transport and dials peers.
pub(crate) use connection::PeerPool;
pub(crate) use peer::Transport;
