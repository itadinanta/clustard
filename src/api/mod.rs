//! The public API: the running [`ClusterNode`] (poll loop, lifecycle,
//! ephemeral allocation) and the ask/tell [`Client`] handle it hands out
//! (DESIGN § 9, § 11).

mod client;
mod node;

pub use client::{AskBuilder, Client};
pub use node::{ClusterNode, ClusterNodeBuilder};
