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
    /// accept only while held; renewal runs on a dedicated interval in
    /// the poll-loop task; on loss, on move-out under a view change, or
    /// on a handler panic halt + unload and release (§ 9.1, § 10). The
    /// granted `Epoch` surfaces as `MsgCtx::epoch` — rnkr-rs's WAL
    /// fencing, generalized.
    ///
    /// Ephemeral targets are **excluded** from the lease path (R-PLC-10):
    /// they are never written to the lease table.
    ///
    /// On the `replicated` backend (`ReplicatedStore`, feature
    /// `replicated`) this policy is **advisory**, not fencing: the
    /// grant is placement-gated and epochs are LWW-merged, so a
    /// concurrent grant cannot be detected, let alone fenced
    /// (DESIGN § 21.4, Q9).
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
    /// Lease renewal interval (≤ lease TTL; a dedicated interval in the
    /// poll-loop task, `Ownership::Exclusive` only).
    pub lease_renew: Duration,

    // — transport / delivery —
    /// Peer connect timeout.
    pub connect_timeout: Duration,
    /// Ask answer / tell ack deadline (per-call override sugar:
    /// `client.ask_with(..).timeout(d)`).
    pub ask_timeout: Duration,
    /// Send attempts: 1 initial + retries.
    pub send_attempts: u32,
    /// View-refresh backoff between retry attempts.
    pub view_refresh_backoff: Duration,
    /// Self-delivery bypass: when the view places a message's target on
    /// this node, hand the envelope straight to the local registry
    /// instead of encoding it and sending it over the node's own peer
    /// connection. Acceptance semantics are identical (ack/refusal after
    /// activation, `Busy` retryable); only the carrier differs. Default
    /// `true`; set `false` for uniform wire routing of every message
    /// (exercises the codec on self-addressed traffic — the behavior
    /// DESIGN § 7 originally prescribed).
    pub local_bypass: bool,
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
            local_bypass: true,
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
    pub fn validate(&self) -> crate::core::Result<()> {
        // Positive-duration invariants: the poll loop ticks on
        // `poll_interval`, divides for the due-renew schedule, and the
        // store stamps TTLs.
        for (name, d) in [
            ("poll_interval", self.poll_interval),
            ("membership_ttl", self.membership_ttl),
            ("lease_ttl", self.lease_ttl),
            ("lease_renew", self.lease_renew),
            ("activation_timeout", self.activation_timeout),
        ] {
            if d.is_zero() {
                return Err(crate::core::Error::Config(format!("{name} must be > 0")));
            }
        }
        // A renew interval longer than the TTL lets leases expire between
        // renewals (§ 10).
        if self.lease_renew > self.lease_ttl {
            return Err(crate::core::Error::Config(format!(
                "lease_renew ({:?}) must be ≤ lease_ttl ({:?})",
                self.lease_renew, self.lease_ttl
            )));
        }
        // Heartbeats must outrun expiry: a poll slower than the TTL lets
        // the row expire between beats.
        if self.poll_interval > self.membership_ttl {
            return Err(crate::core::Error::Config(format!(
                "poll_interval ({:?}) must be ≤ membership_ttl ({:?})",
                self.poll_interval, self.membership_ttl
            )));
        }
        // The ask deadline must not fire before the activation it waits
        // for (§ 12).
        if self.ask_timeout < self.activation_timeout {
            return Err(crate::core::Error::Config(format!(
                "ask_timeout ({:?}) must be ≥ activation_timeout ({:?})",
                self.ask_timeout, self.activation_timeout
            )));
        }
        // Zero-capacity bounded queues panic at construction (tokio mpsc);
        // a zero activation semaphore would deadlock activation.
        for (name, n) in [
            ("mailbox_capacity", self.mailbox_capacity),
            ("peer_queue_frames", self.peer_queue_frames),
            (
                "max_concurrent_activations",
                self.max_concurrent_activations,
            ),
            (
                "ephemeral_registry_capacity",
                self.ephemeral_registry_capacity,
            ),
        ] {
            if n == 0 {
                return Err(crate::core::Error::Config(format!("{name} must be > 0")));
            }
        }
        if self.alloc_probe_cap == 0 {
            return Err(crate::core::Error::Config(
                "alloc_probe_cap must be > 0".into(),
            ));
        }
        // Size caps vs the wire format (R-TRN-5): the target length rides
        // a u16 field, and a frame must fit its 16-byte header.
        if self.max_target_len > u16::MAX as usize {
            return Err(crate::core::Error::Config(format!(
                "max_target_len ({}) exceeds the u16 wire cap",
                self.max_target_len
            )));
        }
        if self.max_frame_len < crate::serialization::HEADER_LEN {
            return Err(crate::core::Error::Config(format!(
                "max_frame_len ({}) is below the {}-byte frame header",
                self.max_frame_len,
                crate::serialization::HEADER_LEN
            )));
        }
        Ok(())
    }
}

/// Tunables of the [`ReplicatedStore`](crate::ReplicatedStore) backend
/// (DESIGN § 21.7, R-MEM-10). Only read when that backend is in use;
/// like every clustard tunable it is **uniform across the cluster**
/// (R-CFG-1).
///
/// All expiry semantics run on the **tokio (monotonic) clock** — the
/// replicated backend has no store server, so "store clock" degenerates
/// to each node's own clock reconciled by gossip (DESIGN § 21.1).
#[cfg(feature = "replicated")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicatedConfig {
    /// Explicit gossip peers (`host:port`), applied at startup only
    /// (R-SED-1). The port is the peer's **gossip** port (its own
    /// `gossip_addr`), not the fabric port. DNS names are re-resolved
    /// at the join loop's pace while the node has not joined — a whole
    /// multi-A answer set (headless Service) becomes one candidate per
    /// resolved address. Entries that resolve to this node's own
    /// gossip address are dropped; an empty, self-only or not-yet-
    /// resolving answer is **not** a single-node mode switch: the loop
    /// keeps polling (the A records may still be filling) and the
    /// gossip listener stays open, so peers can onboard this node.
    pub seeds: Vec<String>,
    /// Bind address of the **second listener** carrying the gossip
    /// plane (§ 21.5): the SWIM envelopes and the lease digest exchange
    /// ride § 6 frames over this port, never the fabric port. Must
    /// differ from the fabric advertise address.
    pub gossip_addr: std::net::SocketAddr,
    /// Backoff start for the seed connection/join loop before the node
    /// has joined (§ 21.5: retry forever, exponential, capped).
    pub seed_backoff: Duration,
    /// Cap of the seed backoff and of the post-join peer-refresh
    /// reconnection backoff (headless-Service re-discovery, § 21.5).
    pub seed_backoff_max: Duration,
    /// SWIM probe interval (foca `probe_period`): membership TTL,
    /// suspicion timing and the poll loop's view tick all derive from
    /// it (R-MEM-7).
    pub swim_interval: Duration,
    /// Indirect probes per failed direct probe (foca
    /// `num_indirect_probes`).
    pub swim_indirect_probes: usize,
    /// Unreachable member suspected → Down after this (foca
    /// `suspect_to_down_after`, R-MEM-8).
    pub swim_suspicion_timeout: Duration,
    /// Interval of the lease-set digest pull against a random peer
    /// (anti-entropy; R-LSE-8).
    pub anti_entropy_interval: Duration,
}

#[cfg(feature = "replicated")]
impl Default for ReplicatedConfig {
    fn default() -> Self {
        Self {
            seeds: Vec::new(),
            // Loopback default matching the fabric default port; the
            // fabric default (`7946` in the example) must differ.
            gossip_addr: ([127, 0, 0, 1], 7946).into(),
            seed_backoff: Duration::from_millis(500),
            seed_backoff_max: Duration::from_secs(30),
            swim_interval: Duration::from_secs(1),
            swim_indirect_probes: 3,
            swim_suspicion_timeout: Duration::from_secs(4),
            anti_entropy_interval: Duration::from_secs(1),
        }
    }
}

#[cfg(feature = "replicated")]
impl ReplicatedConfig {
    /// Validate at construction: the same positive-duration discipline
    /// as [`Config::validate`], plus the mechanism-specific invariants
    /// — the suspicion window must span at least two probe intervals
    /// (one lost probe must not suspect), and the seed backoff cap must
    /// not precede its start.
    pub fn validate(&self) -> crate::core::Result<()> {
        for (name, d) in [
            ("swim_interval", self.swim_interval),
            ("swim_suspicion_timeout", self.swim_suspicion_timeout),
            ("anti_entropy_interval", self.anti_entropy_interval),
            ("seed_backoff", self.seed_backoff),
            ("seed_backoff_max", self.seed_backoff_max),
        ] {
            if d.is_zero() {
                return Err(crate::core::Error::Config(format!("{name} must be > 0")));
            }
        }
        if self.swim_suspicion_timeout < self.swim_interval * 2 {
            return Err(crate::core::Error::Config(format!(
                "swim_suspicion_timeout ({:?}) must be ≥ 2 × swim_interval ({:?})",
                self.swim_suspicion_timeout, self.swim_interval
            )));
        }
        if self.seed_backoff > self.seed_backoff_max {
            return Err(crate::core::Error::Config(format!(
                "seed_backoff ({:?}) must be ≤ seed_backoff_max ({:?})",
                self.seed_backoff, self.seed_backoff_max
            )));
        }
        Ok(())
    }

    /// The membership TTL the poll loop and `ClusterView` see: SWIM
    /// declares a member Down one suspicion window after it stops
    /// answering, so the row's expiry deadline is that window (§ 21.2).
    pub fn membership_ttl(&self) -> Duration {
        self.swim_suspicion_timeout
    }
}
