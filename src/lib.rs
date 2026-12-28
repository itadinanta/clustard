//! clustard — membership + rendezvous (HRW) placement + store-backed
//! leases, with a generic **ask/tell** binary message layer on top.
//!
//! Run your application as a shardable cluster of single-writer actors:
//! every target id is placed deterministically on one live node,
//! messages route to their owner, and liveness and ownership are decided
//! by a coordination store (Postgres, Cassandra, Redis/Valkey, or an
//! in-process test store) or by a SWIM gossip plane with no external
//! service at all — no serde, no runtime framework.
//!
//! # Example
//!
//! A single-node cluster with no infrastructure: the stub store, the
//! loopback carrier, and an echo actor. The same code joins a real
//! cluster by swapping in a [`MembershipStore`] backend and a TCP
//! transport ([`ClusterNodeBuilder`]).
//!
//! ```
//! use std::sync::Arc;
//!
//! use clustard::{ClusterNode, Factory, MsgCtx, NodeIdentity, StubStore, Target, TargetId};
//!
//! /// One actor instance per live target: answer every ask with
//! /// `pong:<payload>`.
//! struct Echo;
//!
//! #[async_trait::async_trait]
//! impl Target for Echo {
//!     async fn tell(self: Arc<Self>, _ctx: MsgCtx, _payload: Vec<u8>) {}
//!
//!     async fn ask(
//!         self: Arc<Self>,
//!         _ctx: MsgCtx,
//!         payload: Vec<u8>,
//!     ) -> std::result::Result<Vec<u8>, Vec<u8>> {
//!         Ok(format!("pong:{}", String::from_utf8_lossy(&payload)).into_bytes())
//!     }
//! }
//!
//! /// The create-or-refuse callback: accept every target placed here.
//! struct EchoFactory;
//!
//! #[async_trait::async_trait]
//! impl Factory for EchoFactory {
//!     async fn activate(&self, _target: TargetId) -> Option<Arc<dyn Target>> {
//!         Some(Arc::new(Echo))
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() -> clustard::Result<()> {
//!     let stub = Arc::new(StubStore::new("127.0.0.1:0"));
//!     let node = ClusterNode::builder()
//!         .identity(NodeIdentity::new("node-a"))
//!         .stores(stub.clone(), stub)
//!         .factory(Arc::new(EchoFactory))
//!         .loopback_transport()
//!         .start()
//!         .await?;
//!
//!     let answer = node
//!         .client()
//!         .ask_anon(TargetId::new(b"leaderboard:eu".to_vec()), b"ping".to_vec())
//!         .await?;
//!     assert_eq!(answer, b"pong:ping");
//!
//!     node.shutdown().await;
//!     Ok(())
//! }
//! ```
//!
//! # Documentation
//!
//! Canonical record of semantics: [`docs/DESIGN.md`](../docs/DESIGN.md)
//! and [`docs/REQUIREMENTS.md`](../docs/REQUIREMENTS.md) — they are the
//! source of truth over the implementation. Stages 1–2 (DESIGN § 18)
//! are implemented; the `benchmark` example
//! (`cargo run --example benchmark -- ping`) runs the fabric end to end
//! on one node, or an in-process N-node cluster over loopback TCP with
//! `--backend memory|postgresql|cassandra|redis|replicated --nodes N`
//! (see `docs/QuickStart.md`). Stage 3's
//! backends implement both store traits against live databases:
//! `PostgresStore` (feature `postgres`, DESIGN § 14), `CassandraStore`
//! (feature `cassandra`, DESIGN § 19) and `RedisStore` (feature `redis`,
//! DESIGN § 20); `MemoryStore` (feature `test-util`) is the in-process
//! test twin of the Postgres semantics on the tokio clock, powering the
//! always-running `tests/memory_store.rs` and `tests/fabric_memory.rs`
//! suites.
//!
//! The parties of messaging are **target ids, not nodes** (R-MSG-1):
//! messages flow `from` → `target` as arbitrary binary payloads; nodes
//! are hosts and routers only.
//!
//! # Module map (DESIGN § 15)
//!
//! **Layer 1 — coordination** (ported from rnkr-rs `rnkr-cluster`):
//! - [`core`] — basics shared by every layer: [`NodeIdentity`] (name +
//!   incarnation boot id), [`TargetId`] (the opaque binary party),
//!   [`Error`]/[`Result`], [`Config`].
//! - [`topology`] — the cluster topology, the **node lease table**:
//!   [`MembershipStore`] (liveness by store-side TTL) and the backend
//!   types ([`StubStore`], `MemoryStore` behind feature `test-util`,
//!   `PostgresStore` behind feature `postgres`, `CassandraStore` behind
//!   feature `cassandra`, `RedisStore` behind feature `redis`).
//! - [`mapping`] — target → node: [`ClusterView`] pure rendezvous/HRW
//!   placement (`owner(target) = argmax hash(member_name ‖ target bytes)`,
//!   pinned seed + framing, content-hash change detection), plus the
//!   **target lease table** [`LeaseStore`] and [`Epoch`] fencing for
//!   non-ephemeral targets.
//!
//! **Layer 2 — fabric** (new, `[proposed]`, crate-internal):
//! - [`serialization`] — message serialization: framed binary,
//!   hand-rolled codec, no serde (DESIGN § 6).
//! - [`transport`] — message transport: one persistent connection per
//!   peer pair, the establishment seam that keeps TLS/mTLS and
//!   alternative carriers open (R-TRN-6/7).
//!
//! **Layer 3 — application seam** (new):
//! - [`routing`] — routing messages to targets: the activation [`Factory`]
//!   (create-or-refuse callback), the per-target [`Target`] handler with
//!   its bounded mailbox (single writer, R-MSG-11), [`MsgCtx`] and
//!   [`EphemeralTarget`] RAII handles (§ 3.1 allocation).
//!
//! **Public API**: [`api`] — [`ClusterNode`] (+ [`ClusterNodeBuilder`])
//! owns everything: poll loop, lifecycle, [`Client`] access and ephemeral
//! allocation; the [`Client`] does ask/tell with sender-side
//! view-refreshed retries, correlated answers, never Ok-and-lost.
//!
//! All public items are also re-exported at the crate root, so
//! `clustard::ClusterNode` and `clustard::api::ClusterNode` are the
//! same type.

pub mod api;
pub mod core;
pub mod mapping;
pub mod routing;
pub mod serialization;
pub mod topology;
pub mod transport;

pub use api::{AskBuilder, Client, ClusterNode, ClusterNodeBuilder};
pub use core::{Config, Error, HandshakePolicy, NodeIdentity, Ownership, Result, TargetId};
pub use mapping::{ClusterView, Epoch, LeaseStore};
pub use routing::{EphemeralTarget, Factory, MsgCtx, Target};
pub use topology::{Member, MembershipStore, StubStore};

#[cfg(feature = "test-util")]
pub use topology::MemoryStore;

#[cfg(feature = "cassandra")]
pub use topology::{CassandraConfig, CassandraStore};

#[cfg(feature = "postgres")]
pub use topology::{ClusterSchema, PostgresStore};

#[cfg(feature = "redis")]
pub use topology::{RedisConfig, RedisStore};

#[cfg(feature = "replicated")]
pub use core::ReplicatedConfig;
#[cfg(feature = "replicated")]
pub use topology::{ReplicatedStore, SeedResolver, SystemSeedResolver};
