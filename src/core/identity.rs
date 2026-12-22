//! Node identity: a stable **name** for placement plus an **incarnation**
//! id for fencing. Ported verbatim from rnkr-rs
//! `rnkr-cluster/src/identity.rs` (DESIGN § 2, parent ADR-0001 "D1
//! refinement").

use uuid::Uuid;

/// Who this process is in the cluster. Two tokens, one role each:
///
/// * [`name`](Self::name) — **placement**: HRW hashes the name, so it must
///   be stable across restarts (K8s supplies `POD_NAME`); a restarted pod
///   keeps its targets placed on it.
/// * [`boot_id`](Self::boot_id) — **incarnation**: a fresh UUIDv4 minted
///   at process start, never persisted, compared for equality only. Every
///   process start is a new lease holder: the acquire CAS sees a holder
///   change (same name, new boot id) and bumps the epoch, so a restarted
///   pod cannot inherit the previous boot's lease.
///
/// Node identity exists for membership, incarnation fencing and the
/// connection handshake — never as a message party: the parties of
/// messaging are target ids (DESIGN § 2, R-MSG-1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeIdentity {
    /// Stable node name (`members.node_id`); injectable, restart-stable.
    pub name: String,
    /// Incarnation id, unique per process start, equality-only.
    pub boot_id: Uuid,
}

impl NodeIdentity {
    /// Identity `name` with a freshly minted incarnation id.
    pub fn new(name: impl Into<String>) -> Self {
        let _ = name;
        // Stage 1: `Self { name: name.into(), boot_id: Uuid::new_v4() }`.
        todo!()
    }

    /// Identity with an explicit incarnation id — for tests and golden
    /// vectors; production code mints a fresh one via [`Self::new`].
    pub fn with_boot_id(name: impl Into<String>, boot_id: Uuid) -> Self {
        Self {
            name: name.into(),
            boot_id,
        }
    }
}

impl std::fmt::Display for NodeIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}@{}", self.name, self.boot_id)
    }
}
