//! The caller-visible error surface (DESIGN § 13). Library-internal
//! retries absorb transient Nacks; the enum below is what callers see.

/// Failure surfaced to the caller of a store, node or client operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// The coordination store failed (connection, query, conditional-write
    /// retry exhaustion) — the ported rnkr-rs `ClusterError::Store`.
    #[error("cluster store error: {0}")]
    Store(String),
    /// No live member set yet (or the store was unreachable at the last
    /// poll): placement cannot answer (R-MEM).
    #[error("no cluster view available yet")]
    NoView,
    /// Peer connect/write failed.
    #[error("peer unreachable: {0}")]
    Unreachable(String),
    /// Send attempts exhausted; the views never agreed on a reachable
    /// owner (R-MSG-4: never Ok-and-lost).
    #[error("placement retries exhausted")]
    PlacementExhausted,
    /// Ask: answer deadline; tell: ack deadline.
    #[error("timed out")]
    Timeout,
    /// The remote handler ran and returned `Err` (`ask` only; carried by
    /// the answer frame's `status=Error` payload). Distinct from
    /// [`Error::NotAccepted`] (delivery or activation refused before the
    /// handler ran): here the target accepted the message and its logic
    /// failed. Added by the examples/benchmark spike, owner-approved
    /// 2026-12-22 (DESIGN § 13). The string is the remote diagnostic —
    /// untrusted text from the peer.
    #[error("remote handler error: {0}")]
    Remote(String),
    /// Config validation or builder-precondition failure at construction
    /// time (`Config::validate`, `ClusterNode::builder()…start()`).
    #[error("invalid configuration: {0}")]
    Config(String),
    /// Mailbox / pending-activation slot full after retries (R-MSG-8).
    #[error("target busy")]
    Busy,
    /// The receiver's application refused: shutdown, malformed frame,
    /// protocol version, oversized, or the factory returned `None`.
    /// Non-retryable (R-PLC-12).
    #[error("message not accepted")]
    NotAccepted,
    /// `from` is not a target this node hosts — failed before any network
    /// attempt (R-ID-4).
    #[error("`from` target is not hosted by this node")]
    NotHosted,
    /// Ephemeral allocation hit the probe cap (DESIGN § 3.1).
    #[error("ephemeral allocation probe cap exhausted")]
    AllocExhausted,
    /// Target or payload over the configured cap (R-TRN-5).
    #[error("{field} too long: {len} bytes")]
    TooLong {
        /// Which field was over its cap (e.g. `"target"`, `"payload"`).
        field: String,
        /// Its actual length in bytes.
        len: usize,
    },
    /// The node is shutting down.
    #[error("node is shutting down")]
    Shutdown,
    /// The node is no longer part of the cluster: the replicated backend's
    /// gossip layer declared it Down and it removed itself (clustard
    /// ADR-0001 amendment, DESIGN § 21.5). Store operations fail fast —
    /// the process should exit and be restarted by its supervisor, which
    /// re-joins with a fresh incarnation.
    #[error("node removed from cluster: {0}")]
    LeftCluster(String),
}

/// Convenience alias for clustard results (ported from rnkr-rs
/// `store::Result`).
pub type Result<T> = std::result::Result<T, Error>;
