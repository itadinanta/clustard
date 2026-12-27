//! [`NodeIdentity`]: the node's identity tokens (DESIGN § 2,
//! `[verified-in-rnkr]` — ported from rnkr-rs `identity.rs`).

use uuid::Uuid;

/// Fallback node name when neither the constructor argument nor
/// `CLUSTARD_NODE_NAME` supplies one (single-node/dev default).
const DEFAULT_NODE_NAME: &str = "node-0";

/// The node's identity: stable name, per-incarnation boot id, display
/// address.
///
/// See DESIGN § 2 for what each token proves: the **name** is stable across
/// restarts (same StatefulSet ordinal → same placements); the **boot id**
/// distinguishes two processes claiming the same name (never persisted — a
/// persisted boot id is a zombie); the address is display/store metadata,
/// never identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeIdentity {
    node_id: String,
    boot_id: Uuid,
    address: String,
}

impl NodeIdentity {
    /// Name from the argument, or from `CLUSTARD_NODE_NAME` when empty, or
    /// the `DEFAULT_NODE_NAME` constant when neither is set; a fresh
    /// random boot id (never persisted); empty address until the node
    /// sets it.
    ///
    /// The boot id is a **UUIDv7** (millisecond-ordered random): the
    /// replicated backend's incarnation-conflict rule compares boot ids
    /// by bytes, and a random UUIDv4 loses that comparison against the
    /// id a peer remembers for the name half the time, locking a
    /// restarted node out permanently (DESIGN § 21.6, clustard ADR-0001
    /// amendment). The store-backed backends never order boot ids, so
    /// they are unaffected (equality-only semantics per § 2 hold there
    /// unchanged).
    pub fn new(node_id: impl Into<String>) -> Self {
        let node_id: String = node_id.into();
        let node_id = match node_id.as_str() {
            "" => std::env::var("CLUSTARD_NODE_NAME")
                .ok()
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| {
                    tracing::warn!(
                        "no node name given and CLUSTARD_NODE_NAME unset; using \
                         {DEFAULT_NODE_NAME:?} (single-node default)"
                    );
                    DEFAULT_NODE_NAME.to_owned()
                }),
            name => name.to_owned(),
        };
        Self {
            node_id,
            boot_id: Uuid::now_v7(),
            address: String::new(),
        }
    }

    /// Identity with an explicit name, boot id and address — for tests,
    /// golden vectors and the node's own post-bind reconstruction;
    /// production code mints a fresh boot id via [`Self::new`].
    pub fn with_boot_id(node_id: impl Into<String>, boot_id: Uuid, address: String) -> Self {
        Self {
            node_id: node_id.into(),
            boot_id,
            address,
        }
    }

    /// Stable across restarts; the placement input (§ 4).
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// Unique per process start; equality on the store-backed backends,
    /// byte-ordered on the replicated one (newer incarnation wins,
    /// DESIGN § 21.6 — UUIDv7 makes that order real, § 2).
    pub fn boot_id(&self) -> Uuid {
        self.boot_id
    }

    /// Where peers reach this node (display/store metadata).
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Human-readable `node_id@boot`, the id frames and logs carry.
    pub fn display(&self) -> String {
        self.to_string()
    }
}

impl std::fmt::Display for NodeIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}@{}", self.node_id, self.boot_id)
    }
}
