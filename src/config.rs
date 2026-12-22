//! [`Config`]: one plain struct, defaults from REQUIREMENTS § 12; the
//! library imposes no config format (the parent project layers TOML /
//! env / CLI at its binary boundary, DESIGN § 12).

use std::time::Duration;

/// Ownership policy for targets this node's view places on it (DESIGN
/// § 10, R-LSE-6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Ownership {
    /// Accept every target the view places here: at-least-once, split
    /// view duplicates possible.
    #[default]
    View,
    /// Acquire the target's lease before accepting its first message;
    /// accept only while held; renewal rides the poll loop; on loss
    /// halt + unload (§ 9.1, § 10). The granted `Epoch` surfaces as
    /// `MsgCtx::epoch` — rnkr-rs's WAL fencing, generalized.
    ///
    /// Ephemeral targets are **excluded** from the lease path (R-PLC-10):
    /// they are never written to the lease table.
    Exclusive,
}

/// How to treat a peer whose `Hello` boot id disagrees with the view's
/// row (DESIGN § 8; open question Q3 — default is log-and-serve:
/// rejecting could lock out a peer whose view is fresher than the
/// store's).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HandshakePolicy {
    /// Log a warning and serve anyway.
    #[default]
    LogAndServe,
    /// Refuse the connection (strict).
    Reject,
}

/// All tunables with defaults (REQUIREMENTS § 12 table, DESIGN § 12).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    // — coordination (poll loop, membership, leases) —
    /// Heartbeat + view-refresh interval.
    pub poll_interval: Duration,
    /// Store-side membership TTL.
    pub membership_ttl: Duration,
    /// Store-side lease TTL.
    pub lease_ttl: Duration,
    /// Lease renewal interval (≤ lease TTL; fires on its own schedule
    /// riding the poll tick).
    pub lease_renew: Duration,

    // — transport / delivery —
    /// Peer connect timeout.
    pub connect_timeout: Duration,
    /// Ask response / tell ack deadline (per-call override sugar:
    /// `client.ask_with(..).timeout(d)`).
    pub ask_timeout: Duration,
    /// Send attempts: 1 initial + retries.
    pub send_attempts: u32,
    /// View-refresh backoff between retry attempts.
    pub view_refresh_backoff: Duration,
    /// How to treat boot-id-mismatched `Hello`s (Q3).
    pub handshake_policy: HandshakePolicy,

    // — targets / activation —
    /// Per-target mailbox capacity (bounded mpsc).
    pub mailbox_capacity: usize,
    /// Concurrent `factory.activate` calls allowed.
    pub max_concurrent_activations: usize,
    /// One activation must finish inside this (ask timeout must exceed
    /// it — a cold activation must fit inside a default ask).
    pub activation_timeout: Duration,
    /// Live targets per node; 0 = unlimited.
    pub max_live_targets: usize,
    /// Ownership policy (§ 10).
    pub ownership: Ownership,

    // — peer plumbing —
    /// Peer write-queue depth in frames (backpressure, R-MSG-8).
    pub peer_queue_frames: usize,

    // — ephemeral allocation (DESIGN § 3.1) —
    /// Ephemeral registry capacity per node.
    pub ephemeral_registry_capacity: usize,
    /// Candidate probes per `allocate()` before `AllocExhausted`.
    pub alloc_probe_cap: u32,

    // — size caps (R-TRN-5) —
    /// Max target id length in bytes.
    pub max_target_len: usize,
    /// Max payload length in bytes.
    pub max_payload_len: usize,
    /// Max total frame size in bytes.
    pub max_frame_len: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(1),
            membership_ttl: Duration::from_secs(3),
            lease_ttl: Duration::from_secs(15),
            lease_renew: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            ask_timeout: Duration::from_secs(10),
            send_attempts: 3,
            view_refresh_backoff: Duration::from_millis(100),
            handshake_policy: HandshakePolicy::default(),
            mailbox_capacity: 1024,
            max_concurrent_activations: 64,
            activation_timeout: Duration::from_secs(10),
            max_live_targets: 0,
            ownership: Ownership::default(),
            peer_queue_frames: 256,
            ephemeral_registry_capacity: 65_536,
            alloc_probe_cap: 10_000,
            max_target_len: 1024,
            max_payload_len: 1 << 20,
            max_frame_len: 4 << 20,
        }
    }
}

impl Config {
    /// Validate at construction (DESIGN § 12): TTLs > 0, lease TTL ≥
    /// renew interval, poll interval ≤ membership TTL (heartbeats must
    /// outrun expiry), activation timeout > 0, mailbox capacity > 0, ask
    /// timeout ≥ activation timeout.
    pub fn validate(&self) -> crate::error::Result<()> {
        let _ = self;
        todo!()
    }
}
