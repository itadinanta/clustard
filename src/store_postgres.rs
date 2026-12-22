//! The Postgres coordination store (DESIGN § 14, feature `postgres`,
//! `[verified-in-rnkr, schema generalized]`). Ported from rnkr-rs
//! `rnkr-cluster/src/postgres_store.rs`: one type implements **both**
//! traits over one deadpool pool; DDL auto-creates
//! (`CREATE SCHEMA IF NOT EXISTS`, tables `IF NOT EXISTS`).
//!
//! Schema (generalized: `target bytea` replaces rnkr's `board_key text`):
//!
//! ```text
//! members(node_id text PRIMARY KEY, boot_id text NOT NULL,
//!         address text NOT NULL, expires_at timestamptz NOT NULL)
//!
//! leases(target bytea PRIMARY KEY,          -- the general target blob
//!        node_id text NOT NULL, boot_id text NOT NULL,
//!        epoch bigint NOT NULL, expires_at timestamptz NOT NULL)
//! ```
//!
//! Stage 3 lands the implementation: the driver deps (`deadpool-postgres`,
//! `tokio-postgres`, `tokio-postgres-rustls`/rustls with the **ring**
//! provider — parent ADR-0007), the SQL catalog in
//! `query/queries.toml` (section `postgres.cluster`, embedded with
//! `include_str!`, rendered at connect — no statement literals in store
//! code), and the live-gated suite `CLUSTARD_POSTGRES_TEST=1` (R-TST-4).

use async_trait::async_trait;
use std::time::Duration;

use crate::{
    error::Result,
    identity::NodeIdentity,
    store::{Epoch, LeaseStore, Member, MembershipStore},
    target::TargetId,
};

/// Where the two tables live: schema name plus an optional table-name
/// prefix (ported from rnkr-rs `ClusterSchema`).
#[derive(Debug, Clone)]
pub struct ClusterSchema {
    /// Schema to auto-create and own.
    pub schema: String,
    /// Optional table-name prefix (e.g. `"cluster_"`).
    pub prefix: Option<String>,
}

/// Both coordination traits over one deadpool pool: the membership table
/// (topology) and the target lease table (non-ephemeral exclusivity).
///
/// All expiry is store-side; the acquire is the single-statement CAS and
/// release expires-but-keeps-the-row, per the ported rnkr-rs statements
/// (verified live on PostgreSQL 19).
#[derive(Debug)]
pub struct PostgresStore {
    /// Opaque until Stage 3: the deadpool pool lives here.
    _private: (),
}

impl PostgresStore {
    /// Connect to the database at `dsn`, create schema/tables if absent,
    /// render the catalog statements (DESIGN § 14).
    pub async fn connect(_dsn: &str, _schema: ClusterSchema) -> Result<Self> {
        todo!() // Stage 3.
    }
}

#[async_trait]
impl MembershipStore for PostgresStore {
    async fn heartbeat(&self, _me: &NodeIdentity, _ttl: Duration) -> Result<()> {
        todo!() // Stage 3: upsert on name, replacing boot id (incarnation takeover).
    }

    async fn members(&self) -> Result<Vec<Member>> {
        todo!() // Stage 3: WHERE expires_at > now() ORDER BY node_id.
    }

    async fn leave(&self, _me: &NodeIdentity) -> Result<()> {
        todo!() // Stage 3: DELETE … WHERE node_id = $1 AND boot_id = $2.
    }
}

#[async_trait]
impl LeaseStore for PostgresStore {
    async fn try_acquire(
        &self,
        _target: &TargetId,
        _me: &NodeIdentity,
        _ttl: Duration,
    ) -> Result<Option<Epoch>> {
        todo!() // Stage 3: INSERT … ON CONFLICT (target) DO UPDATE … (single CAS).
    }

    async fn renew(
        &self,
        _me: &NodeIdentity,
        _targets: &[TargetId],
        _ttl: Duration,
    ) -> Result<Vec<TargetId>> {
        todo!() // Stage 3: batch UPDATE … RETURNING target (still-held set).
    }

    async fn release(&self, _target: &TargetId, _me: &NodeIdentity) -> Result<()> {
        todo!() // Stage 3: expire but keep the row (epoch monotonicity).
    }

    async fn release_all(&self, _me: &NodeIdentity) -> Result<()> {
        todo!() // Stage 3: same, holder-guarded.
    }
}
