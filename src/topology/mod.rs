//! Cluster topology: the **node lease table** — who is alive, on the
//! store's clock (DESIGN § 5). The [`MembershipStore`] trait is the
//! seam; the backend types (one per backend, each also implementing the
//! target-lease trait [`LeaseStore`](crate::LeaseStore), parent
//! ADR-0001 "D1 refinement") live here beside it.

mod membership;
mod stub;

#[cfg(feature = "test-util")]
mod memory;

#[cfg(feature = "postgres")]
mod postgres;

#[cfg(feature = "cassandra")]
mod cassandra;

#[cfg(feature = "redis")]
mod redis;

#[cfg(feature = "replicated")]
mod replicated;

#[cfg(any(feature = "postgres", feature = "cassandra", feature = "redis"))]
mod catalog;

pub use membership::{Member, MembershipStore};
pub use stub::StubStore;

#[cfg(feature = "test-util")]
pub use memory::MemoryStore;

#[cfg(feature = "cassandra")]
pub use cassandra::{CassandraConfig, CassandraStore};

#[cfg(feature = "postgres")]
pub use postgres::{ClusterSchema, PostgresStore};

#[cfg(feature = "redis")]
pub use redis::{DEFAULT_URL, RedisConfig, RedisStore};

#[cfg(feature = "replicated")]
pub use replicated::{ReplicatedStore, SeedResolver, SystemSeedResolver};
