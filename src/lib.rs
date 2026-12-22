//! clustard — membership + rendezvous (HRW) placement + store-backed
//! leases, with a generic **ask/tell** binary message layer on top.
//!
//! Canonical record of semantics: [`docs/DESIGN.md`](../docs/DESIGN.md)
//! and [`docs/REQUIREMENTS.md`](../docs/REQUIREMENTS.md) — they are the
//! source of truth over this scaffold. Every item here is a **stub**:
//! signatures and invariants only, bodies `todo!()` until the DESIGN
//! § 18 stages land.
//!
//! ## Layering (DESIGN § 1, module map)
//!
//! **Layer 1 — coordination** (ported from rnkr-rs `rnkr-cluster`):
//! - `identity` — [`NodeIdentity`]: placement name + incarnation boot id.
//! - `store` — the persistence seam: [`MembershipStore`] (topology: the
//!   node lease table, liveness by store-side TTL) and [`LeaseStore`]
//!   (the per-target lease table for non-ephemeral targets); [`Epoch`]
//!   fencing.
//! - `store_stub` — [`StubStore`]: single-node degenerate pair, one code
//!   path with cluster mode (R-SNG).
//! - `store_memory` — `MemoryStore` (feature `test-util`): shared
//!   in-process pair for multi-node tests (R-TST-3).
//! - `store_postgres` — `PostgresStore` (feature `postgres`, Stage 3).
//! - `view` — [`ClusterView`]: pure rendezvous/HRW placement,
//!   `owner(target) = argmax hash(member_name ‖ target bytes)`, pinned
//!   seed + framing, content-hash change detection.
//! - `target` — [`TargetId`]: the opaque binary party of messaging.
//!
//! **Layer 2 — fabric** (new, `[proposed]`):
//! - `proto` — message serialization (crate-internal): framed binary,
//!   hand-rolled codec, no serde (DESIGN § 6).
//! - `transport` — message transport (crate-internal): one persistent
//!   connection per peer pair, the establishment seam that keeps
//!   TLS/mTLS and alternative carriers open (R-TRN-6/7).
//! - `client` — [`Client`]: ask/tell with sender-side view-refreshed
//!   retries, correlated responses, never Ok-and-lost.
//!
//! **Layer 3 — application seam** (new):
//! - `registry` — routing messages to targets: the activation
//!   [`Factory`] (create-or-refuse callback), the per-target [`Target`]
//!   handler with its bounded mailbox (single writer, R-MSG-11), and
//!   [`EphemeralTarget`] RAII handles (§ 3.1 allocation).
//!
//! **Public API** entry points: [`ClusterNode`] (+ [`ClusterNodeBuilder`])
//! owns everything — poll loop, lifecycle, [`Client`] access and
//! ephemeral allocation; [`Config`] carries the tunables; [`Error`] is
//! the caller-visible failure surface.
//!
//! The parties of messaging are **target ids, not nodes** (R-MSG-1):
//! messages flow `from` → `target` as arbitrary binary payloads; nodes
//! are hosts and routers only.

mod client;
mod config;
mod error;
mod identity;
mod node;
mod proto;
mod registry;
mod store;
mod store_stub;
mod target;
mod transport;
mod view;

#[cfg(feature = "test-util")]
mod store_memory;

#[cfg(feature = "postgres")]
mod store_postgres;

pub use client::{AskBuilder, Client};
pub use config::{Config, HandshakePolicy, Ownership};
pub use error::{Error, Result};
pub use identity::NodeIdentity;
pub use node::{ClusterNode, ClusterNodeBuilder};
pub use registry::{EphemeralTarget, Factory, MsgCtx, Target};
pub use store::{Epoch, LeaseStore, Member, MembershipStore};
pub use store_stub::StubStore;
pub use target::TargetId;
pub use view::ClusterView;

#[cfg(feature = "test-util")]
pub use store_memory::MemoryStore;

#[cfg(feature = "postgres")]
pub use store_postgres::{ClusterSchema, PostgresStore};
