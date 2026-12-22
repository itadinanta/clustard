//! Routing messages to targets: the live-target registry, the activation
//! factory seam, per-target mailboxes and the ephemeral registry
//! (DESIGN § 9 / § 9.1). The public app-facing traits are [`Factory`],
//! [`Target`] and [`MsgCtx`]; [`EphemeralTarget`] handles come from
//! [`ClusterNode::allocate`](crate::ClusterNode::allocate).

mod registry;

pub use registry::{EphemeralTarget, Factory, MsgCtx, Target};
// Stage 2 re-adds `Envelope` here once the node receive path consumes it.
pub(crate) use registry::Registry;
