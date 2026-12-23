//! Message transport: per-peer persistent connections and the
//! **establishment seam** that keeps TLS/mTLS and alternative carriers
//! open (DESIGN § 8, R-TRN-2/3/6/7). Crate-internal: [`node`](crate::ClusterNode)
//! and [`Client`](crate::Client) dispatch through it; callers never see
//! connections.

mod connection;
mod peer;

pub(crate) use connection::{DROPPED_REQUEST_DIAG, PeerConn, PeerPool, Router};
pub(crate) use peer::{LoopbackTransport, PeerStream, TcpTransport, Transport};
