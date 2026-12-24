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
//! Semantics carried over verbatim from the rnkr-rs statements (verified
//! live on PostgreSQL 19 there, re-verified live here — live suite in
//! `tests/postgres_store.rs`, `CLUSTARD_POSTGRES_TEST=1`): all expiry is
//! store-side `now()`; the acquire is a single-statement CAS; release
//! expires but keeps the row (epoch lineage stays monotonic); renew
//! returns the still-held set via `RETURNING`.
//!
//! Statements live in the catalog `query/queries.toml` (section
//! `postgres.cluster`), embedded with `include_str!` and rendered at
//! connect — no statement literals in this file. Parsing is `toml_edit`
//! with default features off (serde-free, ADR-0003 spirit). Peer transport
//! is out of scope here: the driver connects with `NoTls` (v1 is plaintext
//! inside the trusted network; TLS rides the parent ADR-0007 revisit).

use std::{str::FromStr, time::Duration};

use async_trait::async_trait;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod, Runtime};
use tokio_postgres::{NoTls, Row};
use toml_edit::{DocumentMut, Item};

use crate::{
    core::{Error, NodeIdentity, Result, TargetId},
    mapping::{Epoch, LeaseStore},
    topology::{Member, MembershipStore},
};

/// The whole statement catalog, embedded at compile time (DESIGN § 15:
/// `query/queries.toml` at the crate root).
const QUERIES: &str = include_str!("../../query/queries.toml");

/// The catalog section this store renders (a dotted table path).
const CATALOG_SECTION: &str = "postgres.cluster";

/// Catalog keys: `[<section>.statements.<key>]`.
const KEY_MEMBER_UPSERT: &str = "member_upsert";
const KEY_MEMBER_SELECT_LIVE: &str = "member_select_live";
const KEY_MEMBER_LEAVE: &str = "member_leave";
const KEY_LEASE_TRY_ACQUIRE: &str = "lease_try_acquire";
const KEY_LEASE_RENEW: &str = "lease_renew";
const KEY_LEASE_RELEASE: &str = "lease_release";
const KEY_LEASE_RELEASE_ALL: &str = "lease_release_all";

/// Catalog keys: `[<section>.ddl.<key>]`, executed in this order at
/// connect (idempotent `IF NOT EXISTS` throughout).
const DDL_KEYS: [&str; 5] = [
    "create_schema",
    "create_members",
    "create_leases",
    "create_members_expiry_index",
    "create_leases_holder_index",
];

/// Catalog placeholder variable names (the `{…}` tokens rendered into the
/// templates).
const VAR_SCHEMA: &str = "schema";
const VAR_MEMBERS: &str = "members";
const VAR_LEASES: &str = "leases";
const VAR_MEMBERS_NAME: &str = "members_name";
const VAR_LEASES_NAME: &str = "leases_name";

/// Unqualified coordination table names — same identifiers as the
/// placeholders that receive them, distinct roles.
const TABLE_NAME_MEMBERS: &str = "members";
const TABLE_NAME_LEASES: &str = "leases";

/// Pool size: the coordination store is a low-rate poll loop plus lease
/// CAS, never a hot data path (same sizing as rnkr's cluster pool).
const POOL_MAX_SIZE: usize = 16;

/// Where the two tables live: schema name plus an optional table-name
/// prefix (ported from rnkr-rs `ClusterSchema`).
#[derive(Debug, Clone)]
pub struct ClusterSchema {
    /// Schema to auto-create and own: `[a-z][a-z0-9_]{0,47}`.
    pub schema: String,
    /// Optional table-name prefix prepended to both table names
    /// (e.g. `Some("c_")` → tables `c_members`, `c_leases`).
    pub prefix: Option<String>,
}

impl ClusterSchema {
    fn members(&self) -> String {
        qualified_name(self.prefix.as_deref(), &self.schema, TABLE_NAME_MEMBERS)
    }

    fn leases(&self) -> String {
        qualified_name(self.prefix.as_deref(), &self.schema, TABLE_NAME_LEASES)
    }

    /// Unqualified (prefixed) table names — CREATE INDEX names must not
    /// carry the schema qualifier.
    fn members_name(&self) -> String {
        table_name(self.prefix.as_deref(), TABLE_NAME_MEMBERS)
    }

    fn leases_name(&self) -> String {
        table_name(self.prefix.as_deref(), TABLE_NAME_LEASES)
    }
}

/// Prepared statement set (text only; `prepare_cached` per pooled
/// connection, matching the rnkr-rs cluster store).
#[derive(Debug)]
struct Statements {
    member_upsert: String,
    member_select_live: String,
    member_leave: String,
    lease_try_acquire: String,
    lease_renew: String,
    lease_release: String,
    lease_release_all: String,
    ddl: Vec<String>,
}

impl Statements {
    /// Parses the embedded catalog, validates `schema` identifiers and
    /// renders every template (a leftover placeholder fails the build).
    fn build(schema: &ClusterSchema) -> Result<Self> {
        validate_schema(&schema.schema)?;
        if let Some(prefix) = &schema.prefix {
            validate_prefix(prefix)?;
        }
        let document = QUERIES
            .parse::<DocumentMut>()
            .map_err(|err| catalog_err(format!("parsing failed: {err}")))?;
        let members = schema.members();
        let leases = schema.leases();
        let members_name = schema.members_name();
        let leases_name = schema.leases_name();
        let vars = [
            (VAR_SCHEMA, schema.schema.as_str()),
            (VAR_MEMBERS, members.as_str()),
            (VAR_LEASES, leases.as_str()),
            (VAR_MEMBERS_NAME, members_name.as_str()),
            (VAR_LEASES_NAME, leases_name.as_str()),
        ];
        let statement = |key: &str| render(template(&document, "statements", key)?, &vars);
        Ok(Self {
            member_upsert: statement(KEY_MEMBER_UPSERT)?,
            member_select_live: statement(KEY_MEMBER_SELECT_LIVE)?,
            member_leave: statement(KEY_MEMBER_LEAVE)?,
            lease_try_acquire: statement(KEY_LEASE_TRY_ACQUIRE)?,
            lease_renew: statement(KEY_LEASE_RENEW)?,
            lease_release: statement(KEY_LEASE_RELEASE)?,
            lease_release_all: statement(KEY_LEASE_RELEASE_ALL)?,
            ddl: DDL_KEYS
                .iter()
                .map(|key| render(template(&document, "ddl", key)?, &vars))
                .collect::<Result<Vec<_>>>()?,
        })
    }
}

/// Both coordination traits over one deadpool pool: the membership table
/// (topology) and the target lease table (non-ephemeral exclusivity).
///
/// All expiry is store-side; the acquire is the single-statement CAS and
/// release expires-but-keeps-the-row, per the ported rnkr-rs statements
/// (verified live on PostgreSQL 19).
#[derive(Debug)]
pub struct PostgresStore {
    pool: Pool,
    statements: Statements,
    /// This node's peer-reachable address, carried in every membership
    /// row: the address belongs to the process, the identity to the
    /// traits (same convention as [`StubStore`](super::StubStore), whose
    /// constructor takes it for the same reason — `heartbeat` carries no
    /// address parameter).
    address: String,
}

impl PostgresStore {
    /// Connect to the database at `dsn` (a libpq connection string:
    /// `postgres://user:pass@host:port/dbname` or `keyword=value` pairs),
    /// create schema/tables if absent, and render the catalog statements
    /// (DESIGN § 14). `address` (`host:port`, resolved by the caller) is
    /// what this node writes into its membership row for peers to dial.
    pub async fn connect(
        dsn: &str,
        schema: ClusterSchema,
        address: impl Into<String>,
    ) -> Result<Self> {
        let statements = Statements::build(&schema)?;
        let pg_config =
            tokio_postgres::Config::from_str(dsn).map_err(|err| store_err("parsing dsn", err))?;
        let manager = Manager::from_config(
            pg_config,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        let pool = Pool::builder(manager)
            .runtime(Runtime::Tokio1)
            .max_size(POOL_MAX_SIZE)
            .build()
            .map_err(|err| store_err("building pool", err))?;
        let client = pool
            .get()
            .await
            .map_err(|err| store_err("connecting cluster store", err))?;
        for statement in &statements.ddl {
            client
                .execute(statement, &[])
                .await
                .map_err(|err| store_err(format!("running ddl: {statement}"), err))?;
        }
        Ok(Self {
            pool,
            statements,
            address: address.into(),
        })
    }

    /// A pooled connection, or a [`Error::Store`] describing `context`.
    async fn client(&self, context: &str) -> Result<deadpool_postgres::Client> {
        self.pool.get().await.map_err(|err| store_err(context, err))
    }
}

#[async_trait]
impl MembershipStore for PostgresStore {
    async fn heartbeat(&self, me: &NodeIdentity, ttl: Duration) -> Result<()> {
        let context = "heartbeat";
        let client = self.client(context).await?;
        let statement = client
            .prepare_cached(&self.statements.member_upsert)
            .await
            .map_err(|err| store_err(context, err))?;
        client
            .execute(
                &statement,
                &[
                    &me.node_id().to_string(),
                    &me.boot_id().to_string(),
                    &self.address,
                    &ttl_ms(ttl),
                ],
            )
            .await
            .map_err(|err| store_err(context, err))?;
        Ok(())
    }

    async fn members(&self) -> Result<Vec<Member>> {
        let context = "reading members";
        let client = self.client(context).await?;
        let statement = client
            .prepare_cached(&self.statements.member_select_live)
            .await
            .map_err(|err| store_err(context, err))?;
        let rows = client
            .query(&statement, &[])
            .await
            .map_err(|err| store_err(context, err))?;
        Ok(rows.iter().map(member_from_row).collect())
    }

    async fn leave(&self, me: &NodeIdentity) -> Result<()> {
        let context = "leaving";
        let client = self.client(context).await?;
        let statement = client
            .prepare_cached(&self.statements.member_leave)
            .await
            .map_err(|err| store_err(context, err))?;
        client
            .execute(&statement, &[&me.node_id(), &me.boot_id().to_string()])
            .await
            .map_err(|err| store_err(context, err))?;
        Ok(())
    }
}

#[async_trait]
impl LeaseStore for PostgresStore {
    async fn try_acquire(
        &self,
        target: &TargetId,
        me: &NodeIdentity,
        ttl: Duration,
    ) -> Result<Option<Epoch>> {
        let context = format!("acquiring lease {target:?}");
        let client = self.client(&context).await?;
        let statement = client
            .prepare_cached(&self.statements.lease_try_acquire)
            .await
            .map_err(|err| store_err(&context, err))?;
        let row = client
            .query_opt(
                &statement,
                &[
                    &target.as_bytes(),
                    &me.node_id(),
                    &me.boot_id().to_string(),
                    &ttl_ms(ttl),
                ],
            )
            .await
            .map_err(|err| store_err(&context, err))?;
        // Zero rows: a different live holder owns it (the CAS matched nothing).
        Ok(row.map(|row| row.get::<_, i64>(0)))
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
        let array: Vec<&[u8]> = targets.iter().map(TargetId::as_bytes).collect();
        let client = self.client(context).await?;
        let statement = client
            .prepare_cached(&self.statements.lease_renew)
            .await
            .map_err(|err| store_err(context, err))?;
        let rows = client
            .query(
                &statement,
                &[
                    &me.node_id(),
                    &me.boot_id().to_string(),
                    &ttl_ms(ttl),
                    &array,
                ],
            )
            .await
            .map_err(|err| store_err(context, err))?;
        let held: Vec<Vec<u8>> = rows
            .iter()
            .map(|row| row.get::<_, &[u8]>(0).to_vec())
            .collect();
        Ok(targets
            .iter()
            .filter(|target| held.iter().any(|h| h == target.as_bytes()))
            .cloned()
            .collect())
    }

    async fn release(&self, target: &TargetId, me: &NodeIdentity) -> Result<()> {
        let context = format!("releasing lease {target:?}");
        let client = self.client(&context).await?;
        let statement = client
            .prepare_cached(&self.statements.lease_release)
            .await
            .map_err(|err| store_err(&context, err))?;
        client
            .execute(
                &statement,
                &[&target.as_bytes(), &me.node_id(), &me.boot_id().to_string()],
            )
            .await
            .map_err(|err| store_err(&context, err))?;
        Ok(())
    }

    async fn release_all(&self, me: &NodeIdentity) -> Result<()> {
        let context = "releasing all leases";
        let client = self.client(context).await?;
        let statement = client
            .prepare_cached(&self.statements.lease_release_all)
            .await
            .map_err(|err| store_err(context, err))?;
        client
            .execute(&statement, &[&me.node_id(), &me.boot_id().to_string()])
            .await
            .map_err(|err| store_err(context, err))?;
        Ok(())
    }
}

/// Rendered membership row → [`Member`].
fn member_from_row(row: &Row) -> Member {
    Member {
        node_id: row.get(0),
        boot_id: row.get(1),
        address: row.get(2),
    }
}

/// Lease TTLs are milliseconds, rendered as the bigint the catalog pins
/// (store-side `now() + $n * interval '1 millisecond'`).
fn ttl_ms(ttl: Duration) -> i64 {
    i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX)
}

/// Schema-qualified (and prefixed) table name: `schema.[prefix]name`.
/// Identifiers are validated before formatting and never quoted.
fn qualified_name(prefix: Option<&str>, schema: &str, name: &str) -> String {
    format!("{schema}.{}", table_name(prefix, name))
}

/// Prefixed table name, unqualified (`[prefix]name`).
fn table_name(prefix: Option<&str>, name: &str) -> String {
    match prefix {
        Some(prefix) => format!("{prefix}{name}"),
        None => name.to_string(),
    }
}

/// Rejects anything that is not a lowercase schema identifier
/// (`[a-z][a-z0-9_]{0,47}`) — the catalog interpolates it unquoted, so
/// only a known-safe shape may reach the server (ported from rnkr-rs).
fn validate_schema(schema: &str) -> Result<()> {
    let valid = !schema.is_empty()
        && schema.len() <= 48
        && schema.starts_with(|c: char| c.is_ascii_lowercase())
        && schema
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(invalid_identifier("schema", schema))
    }
}

/// Rejects anything that is not a non-empty lowercase identifier fragment
/// (`[a-z0-9_]+`), same rule as [`validate_schema`] minus the
/// leading-letter requirement.
fn validate_prefix(prefix: &str) -> Result<()> {
    let valid = !prefix.is_empty()
        && prefix
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(invalid_identifier("table prefix", prefix))
    }
}

fn invalid_identifier(kind: &str, value: &str) -> Error {
    Error::Store(format!(
        "query/queries.toml: invalid {kind} identifier `{value}`"
    ))
}

/// `[<section>.<group>.<key>]` string value from the embedded catalog.
fn template<'d>(document: &'d DocumentMut, group: &str, key: &str) -> Result<&'d str> {
    let mut table = document.as_table();
    for part in CATALOG_SECTION.split('.').chain(std::iter::once(group)) {
        table = table.get(part).and_then(Item::as_table).ok_or_else(|| {
            catalog_err(format!("section `{CATALOG_SECTION}.{group}` is missing"))
        })?;
    }
    table
        .get(key)
        .and_then(Item::as_str)
        .ok_or_else(|| catalog_err(format!("no statement at `{CATALOG_SECTION}.{group}.{key}`")))
}

/// Plain text substitution of the validated identifiers, then a leftover
/// placeholder check: every `{…}` token in this catalog is ours, so any
/// brace that survives means an unknown placeholder reached the server.
fn render(sql: &str, vars: &[(&str, &str)]) -> Result<String> {
    let mut sql = sql.to_string();
    for (name, value) in vars {
        sql = sql.replace(&format!("{{{name}}}"), value);
    }
    if sql.contains(['{', '}']) {
        return Err(catalog_err(format!("unresolved placeholder in: {sql}")));
    }
    Ok(sql)
}

fn catalog_err(reason: impl std::fmt::Display) -> Error {
    Error::Store(format!("query/queries.toml: {reason}"))
}

fn store_err(context: impl std::fmt::Display, err: impl std::fmt::Display) -> Error {
    Error::Store(format!("postgres {}: {err}", context))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cluster_schema(prefix: Option<&str>) -> ClusterSchema {
        ClusterSchema {
            schema: "clustard".to_string(),
            prefix: prefix.map(str::to_string),
        }
    }

    #[test]
    fn statements_are_qualified_and_complete() {
        let statements = Statements::build(&cluster_schema(None)).unwrap();
        for sql in [
            &statements.member_upsert,
            &statements.member_select_live,
            &statements.member_leave,
            &statements.lease_try_acquire,
            &statements.lease_renew,
            &statements.lease_release,
            &statements.lease_release_all,
        ] {
            assert!(
                sql.contains("clustard.members") || sql.contains("clustard.leases"),
                "{sql}"
            );
            assert!(!sql.contains(['{', '}']), "{sql}");
        }
        // The acquire is a CAS bumping the epoch on holder change;
        // release is an expiry update (never a delete, epochs stay
        // monotonic); the lease key is the generalized bytea target.
        assert!(
            statements
                .lease_try_acquire
                .contains("ON CONFLICT (target) DO UPDATE")
        );
        assert!(statements.lease_try_acquire.contains("RETURNING epoch"));
        assert!(statements.lease_try_acquire.contains("epoch + 1"));
        assert!(
            statements.lease_try_acquire.contains("CASE"),
            "self-renewal must keep the epoch (CASE branch)"
        );
        assert!(statements.lease_release.starts_with("UPDATE "));
        assert!(statements.lease_renew.contains("target = ANY($4)"));
        assert!(
            statements
                .member_leave
                .starts_with("DELETE FROM clustard.members")
        );
        // Every TTL parameter is a pinned bigint (bare $n infers numeric).
        for sql in [
            &statements.member_upsert,
            &statements.lease_try_acquire,
            &statements.lease_renew,
        ] {
            assert!(sql.contains("::bigint * interval '1 millisecond'"), "{sql}");
        }
    }

    #[test]
    fn prefix_is_prepended_to_both_tables() {
        let statements = Statements::build(&cluster_schema(Some("c_"))).unwrap();
        assert!(statements.member_upsert.contains("clustard.c_members"));
        assert!(statements.lease_renew.contains("clustard.c_leases"));
        assert!(!statements.member_upsert.contains("clustard.members"));
        assert!(!statements.lease_renew.contains("clustard.leases"));
    }

    #[test]
    fn ddl_is_idempotent_and_covers_both_tables() {
        let statements = Statements::build(&cluster_schema(None)).unwrap();
        assert_eq!(statements.ddl.len(), DDL_KEYS.len());
        assert_eq!(statements.ddl[0], "CREATE SCHEMA IF NOT EXISTS clustard");
        assert!(statements.ddl[1].contains("clustard.members"));
        assert!(statements.ddl[2].contains("clustard.leases"));
        assert!(statements.ddl[2].contains("target bytea PRIMARY KEY"));
        // Index names stay unqualified (CREATE INDEX rejects a schema-
        // qualified name); the ON-target is the qualified table.
        assert!(statements.ddl[3].contains("members_expires ON clustard.members"));
        assert!(statements.ddl[4].contains("leases_holder ON clustard.leases"));
        for statement in &statements.ddl {
            assert!(statement.contains("IF NOT EXISTS"), "{statement}");
            assert!(!statement.contains(';'), "{statement}");
            assert!(!statement.contains(['{', '}']), "{statement}");
        }
    }

    #[test]
    fn invalid_identifiers_are_rejected_before_the_server() {
        for bad in ["", "Upper", "1x", "a-b", &"x".repeat(49)] {
            let schema = ClusterSchema {
                schema: bad.to_string(),
                prefix: None,
            };
            assert!(
                matches!(Statements::build(&schema), Err(Error::Store(_))),
                "schema `{bad}`"
            );
        }
        for bad in ["", "A_", "x-y"] {
            let schema = ClusterSchema {
                schema: "s".to_string(),
                prefix: Some(bad.to_string()),
            };
            assert!(
                matches!(Statements::build(&schema), Err(Error::Store(_))),
                "prefix `{bad}`"
            );
        }
    }

    #[test]
    fn ttl_fits_the_bigint_milliseconds() {
        assert_eq!(ttl_ms(Duration::from_millis(5)), 5);
        assert_eq!(ttl_ms(Duration::MAX), i64::MAX);
    }
}
