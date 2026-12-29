//! Routing messages to targets: the live-target registry, the activation
//! factory seam, per-target mailboxes and the ephemeral registry
//! (DESIGN § 9 / § 9.1). The public app-facing traits are [`Factory`],
//! [`Target`] and [`MsgCtx`]; [`EphemeralTarget`] handles come from
//! [`ClusterNode::allocate`](crate::ClusterNode::allocate).

mod registry;

pub(crate) use registry::{Envelope, LeaseGate, Registry};
pub use registry::{EphemeralTarget, Factory, MsgCtx, Target};
