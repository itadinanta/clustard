//! The Cassandra coordination store (DESIGN § 19, feature `cassandra`).
//! One type implements **both** store traits over one scylla driver
//! session; DDL auto-creates keyspace and tables (`IF NOT EXISTS`).
//!
//! Schema (three tables — the epoch needs its own, see below):
//!
//! ```text
//! members(node_id text PRIMARY KEY, boot_id text, address text)      -- TTL
//! leases(target blob PRIMARY KEY, node_id text, boot_id text)        -- TTL
//! lease_epoch(target blob PRIMARY KEY, epoch bigint)                 -- durable
//! ```
//!
//! Semantics are the Postgres store's, re-expressed in CQL and
//! **verified live on Apache Cassandra 5.0.9** (live suite
//! `tests/cassandra_store.rs`, `CLUSTARD_CASSANDRA_TEST=1`):
//!
//! - Liveness is the row TTL (`USING TTL ?`, integer seconds — Cassandra
//!   truncates to seconds, so sub-second TTLs round **up** to 1; 0 would
//!   mean *never expire* and is never sent). All expiry stays
//!   store-side (the coordinator's clock); node clocks never enter the
//!   protocol (R-MEM-1).
//! - Cassandra TTLs are **per cell**: [`LeaseStore::renew`] rewrites both
//!   holder cells in one `UPDATE … USING TTL ? SET …`, and the self-
//!   renewal path of [`LeaseStore::try_acquire`] does too — a partial
//!   rewrite would let the untouched cell expire first and split the row.
//! - Conditional writes are LWTs: the `[applied]` boolean decides, and a
//!   rejected LWT returns the current values in **unspecified column
//!   order** (verified: `[applied], target, boot_id, node_id`), so this
//!   store reads them by column name, never by position.
//! - The epoch lives in a durable no-TTL table: a TTL-expired lease row
//!   would otherwise restart the lineage at 1 (the Postgres
//!   release-keeps-the-row rule generalized). The acquire winner bumps it
//!   via a bounded LWT CAS loop; a bump whose lease is stolen mid-flight
//!   burns an epoch — harmless, monotonicity is all fencing needs. After
//!   the bump the winner re-checks the holder row at LOCAL_QUORUM (the
//!   regular-read level that intersects a just-committed LWT).
//!
//! Statements live in the catalog `query/queries.toml` (section
//! `cassandra.cluster`), embedded with `include_str!` and rendered at
//! connect — no statement literals in this file (same discipline as
//! [`PostgresStore`](super::PostgresStore)). Peer transport is out of
//! scope: v1 is plaintext inside the trusted network (parent ADR-0006/7).

use std::time::Duration;

use async_trait::async_trait;
use scylla::{
    client::{
        execution_profile::ExecutionProfile, session::Session, session_builder::SessionBuilder,
    },
    frame::types::Consistency,
    response::query_result::QueryRowsResult,
    serialize::row::SerializeRow,
    statement::prepared::PreparedStatement,
    value::{CqlValue, Row},
};
use toml_edit::DocumentMut;

use super::catalog::{QUERIES, catalog_err, render, template, validate_lowercase, validate_prefix};
use crate::{
    core::{Error, NodeIdentity, Result, TargetId},
    mapping::{Epoch, LeaseStore},
    topology::{Member, MembershipStore},
};

/// The catalog section this store renders (a dotted table path).
const CATALOG_SECTION: &str = "cassandra.cluster";

/// Catalog keys: `[<section>.ddl.<key>]`, executed in this order at
/// connect (idempotent `IF NOT EXISTS` throughout).
const DDL_KEYS: [&str; 5] = [
    "create_keyspace",
    "create_members",
    "create_leases",
    "create_lease_epoch",
    "create_lease_boot_index",
];

/// Catalog placeholder variable names (the `{…}` tokens rendered into the
/// templates).
const VAR_KEYSPACE: &str = "keyspace";
const VAR_MEMBERS: &str = "members";
const VAR_LEASES: &str = "leases";
const VAR_LEASE_EPOCH: &str = "lease_epoch";
const VAR_BOOT_INDEX: &str = "boot_index";
const VAR_REPLICATION_FACTOR: &str = "replication_factor";

/// Unqualified coordination table names — same identifiers as the
/// placeholders that receive them, distinct roles.
const TABLE_NAME_MEMBERS: &str = "members";
const TABLE_NAME_LEASES: &str = "leases";
const TABLE_NAME_LEASE_EPOCH: &str = "lease_epoch";

/// Suffix turning the (prefixed) leases table name into the boot-id
/// secondary index name (unqualified, per CQL).
const BOOT_INDEX_SUFFIX: &str = "_boot";

/// Bounded retries for the durable-epoch LWT CAS loop. Contention on one
/// target's epoch is rare (holder changes are the only writers); a live
/// fight beyond this budget is reported, not spun on.
const EPOCH_CAS_ATTEMPTS: usize = 8;

/// Budget for waiting out the secondary-index build lag: `CREATE INDEX`
/// returns before the index is queryable (`IndexNotAvailableException`
/// on reads until the build finishes), verified live on Cassandra 5.0.9.
const INDEX_PROBE_ATTEMPTS: usize = 50;

/// Delay between index-readiness probe attempts.
const INDEX_PROBE_DELAY: Duration = Duration::from_millis(100);

/// Where the coordination tables live: contact points, keyspace, an
/// optional table-name prefix and the replication factor.
#[derive(Debug, Clone)]
pub struct CassandraConfig {
    /// Contact points, each `host` or `host:port` (the driver defaults
    /// the port to 9042 for bare hosts).
    pub contact_points: Vec<String>,
    /// Keyspace to auto-create and own: `[a-z][a-z0-9_]{0,47}`.
    pub keyspace: String,
    /// Optional table-name prefix prepended to all table names
    /// (e.g. `Some("c_")` → tables `c_members`, `c_leases`,
    /// `c_lease_epoch`).
    pub prefix: Option<String>,
    /// SimpleStrategy replication factor (`>= 1`; clustard deployments
    /// are single-datacenter).
    pub replication_factor: i32,
}

impl CassandraConfig {
    fn members(&self) -> String {
        qualified_name(self.prefix.as_deref(), &self.keyspace, TABLE_NAME_MEMBERS)
    }

    fn leases(&self) -> String {
        qualified_name(self.prefix.as_deref(), &self.keyspace, TABLE_NAME_LEASES)
    }

    fn lease_epoch(&self) -> String {
        qualified_name(
            self.prefix.as_deref(),
            &self.keyspace,
            TABLE_NAME_LEASE_EPOCH,
        )
    }

    /// Unqualified (prefixed) boot-id index name — CREATE INDEX rejects a
    /// keyspace-qualified name.
    fn boot_index(&self) -> String {
        format!(
            "{}{BOOT_INDEX_SUFFIX}",
            table_name(self.prefix.as_deref(), TABLE_NAME_LEASES)
        )
    }
}

/// Rendered statement text (before prepare); mirrors the Postgres store's
/// `Statements` role.
struct Rendered {
    member_upsert: String,
    member_select_all: String,
    member_leave: String,
    lease_acquire: String,
    lease_holder_check: String,
    lease_renew: String,
    lease_release: String,
    lease_targets_by_boot: String,
    lease_epoch_select: String,
    lease_epoch_init: String,
    lease_epoch_bump: String,
    ddl: Vec<String>,
}

impl Rendered {
    /// Parses the embedded catalog, validates `config` identifiers and
    /// renders every template (a leftover placeholder fails the build).
    fn build(config: &CassandraConfig) -> Result<Self> {
        validate_lowercase("keyspace", &config.keyspace)?;
        if let Some(prefix) = &config.prefix {
            validate_prefix(prefix)?;
        }
        if config.replication_factor < 1 {
            return Err(catalog_err(format!(
                "replication_factor must be >= 1, got {}",
                config.replication_factor
            )));
        }
        if config.contact_points.is_empty() {
            return Err(catalog_err("no contact points to connect to"));
        }
        let document = QUERIES
            .parse::<DocumentMut>()
            .map_err(|err| catalog_err(format!("parsing failed: {err}")))?;
        let members = config.members();
        let leases = config.leases();
        let lease_epoch = config.lease_epoch();
        let boot_index = config.boot_index();
        let replication_factor = config.replication_factor.to_string();
        let vars = [
            (VAR_KEYSPACE, config.keyspace.as_str()),
            (VAR_MEMBERS, members.as_str()),
            (VAR_LEASES, leases.as_str()),
            (VAR_LEASE_EPOCH, lease_epoch.as_str()),
            (VAR_BOOT_INDEX, boot_index.as_str()),
            (VAR_REPLICATION_FACTOR, replication_factor.as_str()),
        ];
        let statement = |key: &str| {
            render(
                template(&document, CATALOG_SECTION, "statements", key)?,
                &vars,
            )
        };
        Ok(Self {
            member_upsert: statement("member_upsert")?,
            member_select_all: statement("member_select_all")?,
            member_leave: statement("member_leave")?,
            lease_acquire: statement("lease_acquire")?,
            lease_holder_check: statement("lease_holder_check")?,
            lease_renew: statement("lease_renew")?,
            lease_release: statement("lease_release")?,
            lease_targets_by_boot: statement("lease_targets_by_boot")?,
            lease_epoch_select: statement("lease_epoch_select")?,
            lease_epoch_init: statement("lease_epoch_init")?,
            lease_epoch_bump: statement("lease_epoch_bump")?,
            ddl: DDL_KEYS
                .iter()
                .map(|key| render(template(&document, CATALOG_SECTION, "ddl", key)?, &vars))
                .collect::<Result<Vec<_>>>()?,
        })
    }
}

/// The prepared statement set (one driver-level cache entry each, with
/// the per-statement consistency overrides).
#[derive(Debug)]
struct Prepared {
    member_upsert: PreparedStatement,
    member_select_all: PreparedStatement,
    member_leave: PreparedStatement,
    lease_acquire: PreparedStatement,
    /// Holder re-check after an epoch bump: LOCAL_QUORUM, the regular-read
    /// level guaranteed to intersect a just-committed LWT.
    lease_holder_check: PreparedStatement,
    lease_renew: PreparedStatement,
    lease_release: PreparedStatement,
    lease_targets_by_boot: PreparedStatement,
    lease_epoch_select: PreparedStatement,
    lease_epoch_init: PreparedStatement,
    lease_epoch_bump: PreparedStatement,
}

impl Prepared {
    /// Prepares every rendered statement and waits for the boot-id index
    /// to become queryable (the build lag, see [`INDEX_PROBE_ATTEMPTS`]).
    async fn prepare(session: &Session, rendered: &Rendered) -> Result<Self> {
        let member_upsert = prepare_one(session, "member_upsert", &rendered.member_upsert).await?;
        let member_select_all =
            prepare_one(session, "member_select_all", &rendered.member_select_all).await?;
        let member_leave = prepare_one(session, "member_leave", &rendered.member_leave).await?;
        let lease_acquire = prepare_one(session, "lease_acquire", &rendered.lease_acquire).await?;
        let mut lease_holder_check =
            prepare_one(session, "lease_holder_check", &rendered.lease_holder_check).await?;
        lease_holder_check.set_consistency(Consistency::LocalQuorum);
        let lease_renew = prepare_one(session, "lease_renew", &rendered.lease_renew).await?;
        let lease_release = prepare_one(session, "lease_release", &rendered.lease_release).await?;
        let lease_targets_by_boot = prepare_one(
            session,
            "lease_targets_by_boot",
            &rendered.lease_targets_by_boot,
        )
        .await?;
        let lease_epoch_select =
            prepare_one(session, "lease_epoch_select", &rendered.lease_epoch_select).await?;
        let lease_epoch_init =
            prepare_one(session, "lease_epoch_init", &rendered.lease_epoch_init).await?;
        let lease_epoch_bump =
            prepare_one(session, "lease_epoch_bump", &rendered.lease_epoch_bump).await?;
        wait_for_index(session, &lease_targets_by_boot).await?;
        Ok(Self {
            member_upsert,
            member_select_all,
            member_leave,
            lease_acquire,
            lease_holder_check,
            lease_renew,
            lease_release,
            lease_targets_by_boot,
            lease_epoch_select,
            lease_epoch_init,
            lease_epoch_bump,
        })
    }
}

async fn prepare_one(session: &Session, key: &str, sql: &str) -> Result<PreparedStatement> {
    session
        .prepare(sql)
        .await
        .map_err(|err| store_err(format!("preparing {key}"), err))
}

/// Poll the boot-id index with a trivial query until the server accepts
/// it (or the budget runs out): a freshly created index is briefly not
/// queryable, the error is not distinguishable client-side, so any error
/// is retried within the bounded probe.
async fn wait_for_index(session: &Session, index_query: &PreparedStatement) -> Result<()> {
    let context = "waiting for the boot-id index to become queryable";
    let mut last_err = String::from("probe made no attempt");
    for attempt in 0..INDEX_PROBE_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(INDEX_PROBE_DELAY).await;
        }
        let probe = session
            .execute_unpaged(index_query, ("index-readiness-probe",))
            .await
            .map_err(|err| err.to_string())
            .and_then(|result| {
                result
                    .into_rows_result()
                    .map(|_rows| ())
                    .map_err(|err| err.to_string())
            });
        match probe {
            Ok(()) => return Ok(()),
            Err(err) => {
                tracing::debug!(attempt, %err, "boot-id index not queryable yet");
                last_err = err;
            }
        }
    }
    Err(store_err(context, last_err))
}

/// Both coordination traits over one scylla session: the membership table
/// (topology) and the target lease table plus its durable epoch table
/// (non-ephemeral exclusivity).
///
/// All expiry is the row TTL; acquire is a LWT insert plus the durable
/// epoch bump; release deletes the row but never the lineage (verified
/// live on Apache Cassandra 5.0.9).
#[derive(Debug)]
pub struct CassandraStore {
    session: Session,
    statements: Prepared,
    /// This node's peer-reachable address, carried in every membership
    /// row: the address belongs to the process, the identity to the
    /// traits (same convention as [`PostgresStore`](super::PostgresStore)
    /// — `heartbeat` carries no address parameter).
    address: String,
}

impl CassandraStore {
    /// Connect to the cluster at the config's contact points, create the
    /// keyspace and tables if absent, wait for the boot-id index, and
    /// prepare the catalog statements (DESIGN § 19). `address`
    /// (`host:port`, resolved by the caller) is what this node writes
    /// into its membership row for peers to dial.
    pub async fn connect(config: CassandraConfig, address: impl Into<String>) -> Result<Self> {
        let rendered = Rendered::build(&config)?;
        let profile = ExecutionProfile::builder()
            .consistency(Consistency::One)
            .build();
        let session = SessionBuilder::new()
            .known_nodes(&config.contact_points)
            .default_execution_profile_handle(profile.into_handle())
            .build()
            .await
            .map_err(|err| store_err("connecting cluster store", err))?;
        for cql in &rendered.ddl {
            let result = session
                .query_unpaged(cql.as_str(), ())
                .await
                .map_err(|err| store_err(format!("running ddl: {cql}"), err))?;
            result
                .result_not_rows()
                .map_err(|err| store_err(format!("running ddl: {cql}"), err))?;
        }
        let statements = Prepared::prepare(&session, &rendered).await?;
        Ok(Self {
            session,
            statements,
            address: address.into(),
        })
    }

    /// Execute an unprepared-consistency read, flattening the two-step
    /// result into rows.
    async fn rows(
        &self,
        statement: &PreparedStatement,
        params: impl SerializeRow,
        context: &str,
    ) -> Result<QueryRowsResult> {
        let result = self
            .session
            .execute_unpaged(statement, params)
            .await
            .map_err(|err| store_err(context, err))?;
        result
            .into_rows_result()
            .map_err(|err| store_err(context, err))
    }

    /// Run a conditional write and interpret its `[applied]` result,
    /// exposing the rejected case's current values by column name.
    async fn lwt(
        &self,
        statement: &PreparedStatement,
        params: impl SerializeRow,
        context: &str,
    ) -> Result<LwtOutcome> {
        let rows = self.rows(statement, params, context).await?;
        // The rejected-LWT column order is unspecified (verified live),
        // so the current values are paired with their column names.
        let names: Vec<String> = rows
            .column_specs()
            .iter()
            .map(|spec| spec.name().to_owned())
            .collect();
        let row = rows
            .maybe_first_row::<Row>()
            .map_err(|err| store_err(context, err))?
            .ok_or_else(|| store_err(context, "conditional write returned no result row"))?;
        let applied = matches!(row.columns.first(), Some(Some(CqlValue::Boolean(true))));
        Ok(LwtOutcome {
            applied,
            values: names
                .into_iter()
                .skip(1)
                .zip(row.columns.into_iter().skip(1))
                .collect(),
        })
    }

    /// The current holder pair of `target` at LOCAL_QUORUM, if any row.
    async fn holder(&self, target: &TargetId) -> Result<Option<(String, String)>> {
        let context = "checking the lease holder";
        self.rows(
            &self.statements.lease_holder_check,
            (target.as_bytes(),),
            context,
        )
        .await?
        .maybe_first_row::<(String, String)>()
        .map_err(|err| store_err(context, err))
    }

    /// The durable lineage bump on a holder change: epoch 1 for a target
    /// never leased, `current + 1` otherwise, via a bounded LWT CAS loop.
    async fn bump_epoch(&self, target: &TargetId) -> Result<Epoch> {
        let context = format!("bumping the lease epoch of {target:?}");
        for _ in 0..EPOCH_CAS_ATTEMPTS {
            match self.select_epoch(target).await? {
                Some(epoch) => {
                    let outcome = self
                        .lwt(
                            &self.statements.lease_epoch_bump,
                            (epoch + 1, target.as_bytes(), epoch),
                            &context,
                        )
                        .await?;
                    if outcome.applied {
                        return Ok(epoch + 1);
                    }
                }
                None => {
                    let outcome = self
                        .lwt(
                            &self.statements.lease_epoch_init,
                            (target.as_bytes(),),
                            &context,
                        )
                        .await?;
                    if outcome.applied {
                        return Ok(1);
                    }
                }
            }
        }
        Err(store_err(
            context,
            "epoch CAS contended beyond the retry budget",
        ))
    }

    /// The epoch of a still-held lease (the self-renewal path): the
    /// lineage row exists by construction; an externally wiped one is
    /// re-initialized at 1.
    async fn current_epoch(&self, target: &TargetId) -> Result<Epoch> {
        let context = format!("reading the lease epoch of {target:?}");
        for _ in 0..EPOCH_CAS_ATTEMPTS {
            if let Some(epoch) = self.select_epoch(target).await? {
                return Ok(epoch);
            }
            let outcome = self
                .lwt(
                    &self.statements.lease_epoch_init,
                    (target.as_bytes(),),
                    &context,
                )
                .await?;
            if outcome.applied {
                return Ok(1);
            }
        }
        Err(store_err(
            context,
            "epoch lineage missing beyond the retry budget",
        ))
    }

    async fn select_epoch(&self, target: &TargetId) -> Result<Option<Epoch>> {
        let context = format!("selecting the lease epoch of {target:?}");
        let epoch = self
            .rows(
                &self.statements.lease_epoch_select,
                (target.as_bytes(),),
                &context,
            )
            .await?
            .maybe_first_row::<(i64,)>()
            .map_err(|err| store_err(context, err))?;
        Ok(epoch.map(|(epoch,)| epoch))
    }
}

/// A conditional-write result: the `[applied]` verdict plus the rejected
/// case's current values, keyed by column name (the rejected-LWT column
/// **order** is unspecified — verified live — so lookups are by name).
struct LwtOutcome {
    applied: bool,
    values: Vec<(String, Option<CqlValue>)>,
}

impl LwtOutcome {
    fn text(&self, column: &str) -> Option<&str> {
        self.values
            .iter()
            .find(|(name, _)| name == column)
            .and_then(|(_, value)| match value {
                Some(CqlValue::Text(text)) => Some(text.as_str()),
                _ => None,
            })
    }
}

#[async_trait]
impl MembershipStore for CassandraStore {
    async fn heartbeat(&self, me: &NodeIdentity, ttl: Duration) -> Result<()> {
        let context = "heartbeat";
        self.session
            .execute_unpaged(
                &self.statements.member_upsert,
                (
                    me.node_id(),
                    me.boot_id().to_string().as_str(),
                    self.address.as_str(),
                    ttl_secs(ttl),
                ),
            )
            .await
            .map_err(|err| store_err(context, err))?;
        Ok(())
    }

    async fn members(&self) -> Result<Vec<Member>> {
        let context = "reading members";
        let members = self
            .rows(&self.statements.member_select_all, (), context)
            .await?
            .rows::<(String, String, String)>()
            .map_err(|err| store_err(context, err))?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|err| store_err(context, err))?;
        // Row order is unspecified in a CQL scan; the content-hashed
        // view sorts before hashing, so the set is what matters.
        Ok(members
            .into_iter()
            .map(|(node_id, boot_id, address)| Member {
                node_id,
                boot_id,
                address,
            })
            .collect())
    }

    async fn leave(&self, me: &NodeIdentity) -> Result<()> {
        let context = "leaving";
        self.lwt(
            &self.statements.member_leave,
            (me.node_id(), me.boot_id().to_string().as_str()),
            context,
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl LeaseStore for CassandraStore {
    async fn try_acquire(
        &self,
        target: &TargetId,
        me: &NodeIdentity,
        ttl: Duration,
    ) -> Result<Option<Epoch>> {
        let context = format!("acquiring lease {target:?}");
        let boot_id = me.boot_id().to_string();
        let outcome = self
            .lwt(
                &self.statements.lease_acquire,
                (
                    target.as_bytes(),
                    me.node_id(),
                    boot_id.as_str(),
                    ttl_secs(ttl),
                ),
                &context,
            )
            .await?;
        if outcome.applied {
            // The row was absent — a holder change: bump the durable
            // epoch, then re-check that my row survived the bump window
            // (a short TTL can lapse mid-CAS and let a stealer in; the
            // bump burns an epoch, which monotonicity tolerates).
            let epoch = self.bump_epoch(target).await?;
            let still_mine = self
                .holder(target)
                .await?
                .is_some_and(|(node, boot)| node == me.node_id() && boot == boot_id);
            return Ok(still_mine.then_some(epoch));
        }
        // Rejected: the current holder is in the result (by column name).
        if outcome.text("node_id") != Some(me.node_id())
            || outcome.text("boot_id") != Some(boot_id.as_str())
        {
            return Ok(None);
        }
        // My own live row: renew it (full-cell rewrite, fresh TTL) and
        // keep the epoch — the Postgres acquire's CASE branch, split out.
        let renewed = self
            .lwt(
                &self.statements.lease_renew,
                (
                    ttl_secs(ttl),
                    me.node_id(),
                    boot_id.as_str(),
                    target.as_bytes(),
                    me.node_id(),
                    boot_id.as_str(),
                ),
                &context,
            )
            .await?;
        if !renewed.applied {
            return Ok(None);
        }
        Ok(Some(self.current_epoch(target).await?))
    }

    async fn renew(
        &self,
        me: &NodeIdentity,
        targets: &[TargetId],
        ttl: Duration,
    ) -> Result<Vec<TargetId>> {
        if targets.is_empty() {
            return Ok(Vec::new());
        }
        let context = "renewing leases";
        let boot_id = me.boot_id().to_string();
        let mut held = Vec::new();
        for target in targets {
            let outcome = self
                .lwt(
                    &self.statements.lease_renew,
                    (
                        ttl_secs(ttl),
                        me.node_id(),
                        boot_id.as_str(),
                        target.as_bytes(),
                        me.node_id(),
                        boot_id.as_str(),
                    ),
                    context,
                )
                .await?;
            if outcome.applied {
                held.push(target.clone());
            }
        }
        Ok(held)
    }

    async fn release(&self, target: &TargetId, me: &NodeIdentity) -> Result<()> {
        let context = format!("releasing lease {target:?}");
        self.lwt(
            &self.statements.lease_release,
            (
                target.as_bytes(),
                me.node_id(),
                me.boot_id().to_string().as_str(),
            ),
            &context,
        )
        .await?;
        Ok(())
    }

    async fn release_all(&self, me: &NodeIdentity) -> Result<()> {
        let context = "releasing all leases";
        let boot_id = me.boot_id().to_string();
        let targets = self
            .rows(
                &self.statements.lease_targets_by_boot,
                (boot_id.as_str(),),
                context,
            )
            .await?
            .rows::<(Vec<u8>,)>()
            .map_err(|err| store_err(context, err))?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|err| store_err(context, err))?;
        // Guarded delete per target; a lost race simply applies nothing.
        for (target,) in targets {
            self.lwt(
                &self.statements.lease_release,
                (target.as_slice(), me.node_id(), boot_id.as_str()),
                context,
            )
            .await?;
        }
        Ok(())
    }
}

/// Lease/member TTLs in Cassandra's unit — whole seconds, rounded **up**
/// (`0` would mean *never expire*, so a sub-second TTL becomes 1).
fn ttl_secs(ttl: Duration) -> i32 {
    i32::try_from(ttl.as_secs().max(1)).unwrap_or(i32::MAX)
}

/// Keyspace-qualified (and prefixed) table name: `keyspace.[prefix]name`.
/// Identifiers are validated before formatting and never quoted.
fn qualified_name(prefix: Option<&str>, keyspace: &str, name: &str) -> String {
    format!("{keyspace}.{}", table_name(prefix, name))
}

/// Prefixed table name, unqualified (`[prefix]name`).
fn table_name(prefix: Option<&str>, name: &str) -> String {
    match prefix {
        Some(prefix) => format!("{prefix}{name}"),
        None => name.to_string(),
    }
}

fn store_err(context: impl std::fmt::Display, err: impl std::fmt::Display) -> Error {
    Error::Store(format!("cassandra {}: {err}", context))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(prefix: Option<&str>) -> CassandraConfig {
        CassandraConfig {
            contact_points: vec!["127.0.0.1:9042".to_string()],
            keyspace: "clustard".to_string(),
            prefix: prefix.map(str::to_string),
            replication_factor: 1,
        }
    }

    #[test]
    fn statements_are_qualified_and_complete() {
        let r = Rendered::build(&config(None)).unwrap();
        for sql in [
            &r.member_upsert,
            &r.member_select_all,
            &r.member_leave,
            &r.lease_acquire,
            &r.lease_holder_check,
            &r.lease_renew,
            &r.lease_release,
            &r.lease_targets_by_boot,
        ] {
            assert!(
                sql.contains("clustard.members") || sql.contains("clustard.leases"),
                "{sql}"
            );
            assert!(!sql.contains(['{', '}']), "{sql}");
        }
        // LWT shape on every conditional write; TTL on every write that
        // carries liveness; the renew rewrites BOTH holder cells.
        assert!(r.lease_acquire.contains("IF NOT EXISTS USING TTL ?"));
        assert!(
            r.lease_renew
                .starts_with("UPDATE clustard.leases USING TTL ? SET")
        );
        assert!(r.lease_renew.contains("IF node_id = ? AND boot_id = ?"));
        assert!(r.lease_release.starts_with("DELETE FROM clustard.leases"));
        assert!(r.lease_release.contains("IF node_id = ? AND boot_id = ?"));
        assert!(r.member_leave.contains("WHERE node_id = ? IF boot_id = ?"));
        assert!(r.lease_targets_by_boot.contains("WHERE boot_id = ?"));
        // The epoch table is durable: no statement touching it carries a
        // TTL, and the bump is a CAS on the expected epoch.
        assert!(
            r.lease_epoch_bump
                .starts_with("UPDATE clustard.lease_epoch")
        );
        assert!(r.lease_epoch_bump.contains("IF epoch = ?"));
        assert!(!r.lease_epoch_init.contains("TTL"));
        assert!(!r.lease_epoch_bump.contains("TTL"));
        // The member set read is a full scan (expired rows vanish
        // server-side), no filtered-scan escape hatch needed.
        assert!(!r.member_select_all.contains("WHERE"));
        assert!(!r.member_select_all.contains("ALLOW FILTERING"));
    }

    #[test]
    fn prefix_is_prepended_to_all_tables_and_the_index() {
        let r = Rendered::build(&config(Some("c_"))).unwrap();
        let all: String = [&r.member_upsert, &r.lease_renew, &r.lease_epoch_bump]
            .into_iter()
            .map(String::as_str)
            .chain(r.ddl.iter().map(String::as_str))
            .collect();
        assert!(all.contains("clustard.c_members"));
        assert!(all.contains("clustard.c_leases"));
        assert!(all.contains("clustard.c_lease_epoch"));
        assert!(r.ddl[4].contains("c_leases_boot ON clustard.c_leases"));
        assert!(!all.contains("clustard.members"));
        assert!(!all.contains("clustard.lease_epoch"));
    }

    #[test]
    fn ddl_is_idempotent_and_covers_keyspace_tables_index() {
        let r = Rendered::build(&config(None)).unwrap();
        assert_eq!(r.ddl.len(), DDL_KEYS.len());
        assert!(r.ddl[0].contains("CREATE KEYSPACE IF NOT EXISTS clustard"));
        assert!(r.ddl[0].contains("{'class': 'SimpleStrategy', 'replication_factor': 1}"));
        assert!(r.ddl[2].contains("target blob PRIMARY KEY"));
        // The epoch table is created after the lease table and never
        // carries a TTL; the index name stays unqualified.
        assert!(r.ddl[3].contains("clustard.lease_epoch"));
        assert!(!r.ddl[3].contains("TTL"));
        assert!(r.ddl[4].contains("IF NOT EXISTS leases_boot ON clustard.leases (boot_id)"));
        for statement in &r.ddl {
            assert!(statement.contains("IF NOT EXISTS"), "{statement}");
            assert!(!statement.contains(';'), "{statement}");
        }
    }

    #[test]
    fn invalid_identifiers_are_rejected_before_the_server() {
        for bad in ["", "Upper", "1x", "a-b", &"x".repeat(49)] {
            let mut cfg = config(None);
            cfg.keyspace = bad.to_string();
            assert!(
                matches!(Rendered::build(&cfg), Err(Error::Store(_))),
                "keyspace `{bad}`"
            );
        }
        for bad in ["", "A_", "x-y"] {
            let mut cfg = config(None);
            cfg.prefix = Some(bad.to_string());
            assert!(
                matches!(Rendered::build(&cfg), Err(Error::Store(_))),
                "prefix `{bad}`"
            );
        }
        let mut cfg = config(None);
        cfg.replication_factor = 0;
        assert!(matches!(Rendered::build(&cfg), Err(Error::Store(_))));
        let mut cfg = config(None);
        cfg.contact_points.clear();
        assert!(matches!(Rendered::build(&cfg), Err(Error::Store(_))));
    }

    #[test]
    fn ttl_rounds_up_to_whole_seconds_and_never_reaches_zero() {
        assert_eq!(ttl_secs(Duration::from_millis(5)), 1);
        assert_eq!(ttl_secs(Duration::ZERO), 1);
        assert_eq!(ttl_secs(Duration::from_millis(1500)), 1);
        assert_eq!(ttl_secs(Duration::from_secs(30)), 30);
        assert_eq!(ttl_secs(Duration::MAX), i32::MAX);
    }
}
