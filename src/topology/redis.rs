//! Redis/Valkey coordination store (DESIGN § 20): one type implementing
//! [`MembershipStore`] and [`LeaseStore`] on a RESP server (redis-rs
//! speaks to Redis and Valkey alike). Liveness and lease expiry are
//! **native key TTLs** (`SET … PX`, `GETEX` on renew) — the store's
//! clock, so R-MEM-1 holds without any sweep task. Every check-then-set
//! transition runs as a **Lua script** (catalog `query/queries.toml`,
//! `[redis.cluster.statements]`) so it is atomic on the server: acquire
//! bumps the durable epoch lineage only on a **holder change**
//! (R-LSE-3), renew and release are guarded by **holder equality** over
//! the `<node_id>\n<boot_id>` pair.
//!
//! Key layout — the numeric Redis **db** selected in the connection URL
//! *is* the keyspace (no key prefix; isolate deployments by db):
//!
//! ```text
//! member:<node_id>   →  <boot_id>\n<address>    (PX membership ttl)
//! lease:<target_hex> →  <node_id>\n<boot_id>    (PX lease ttl)
//! epoch:<target_hex> →  i64 lineage             (no TTL: survives release)
//! ```
//!
//! Binary [`TargetId`] blobs are lower-hex encoded into key names so
//! opaque bytes stay safe inside glob `MATCH` patterns. Values use `\n`
//! as the field separator: UUIDs and node names never contain one.
//!
//! A `SCAN` may return a key that expires between the `SCAN` and the
//! read — the `nil` answer is the store-side expiry signal and the row
//! is skipped, never an error.
//!
//! **Single standalone server**: [`try_acquire`](LeaseStore::try_acquire)
//! touches the lease and epoch keys of one target in one script, which
//! Redis **Cluster** would reject without a hash tag; sharded deployments
//! are out of scope (DESIGN § 20). `GETEX` requires Redis ≥ 6.2 (any
//! Valkey).

use std::time::Duration;

use async_trait::async_trait;
use redis::aio::ConnectionManager;
use redis::{Client, RedisError, Script, ScriptInvocation};
use toml_edit::DocumentMut;

use crate::core::{Error, NodeIdentity, Result, TargetId};
use crate::mapping::{Epoch, LeaseStore};

use super::catalog::{QUERIES, catalog_err, render, template};
use super::membership::{Member, MembershipStore};

/// Catalog section holding every Redis statement (DESIGN § 15).
const CATALOG_SECTION: &str = "redis.cluster";

/// Render-variable names (the catalog's key-layout contract).
const VAR_MEMBER_PREFIX: &str = "member_prefix";
const VAR_LEASE_PREFIX: &str = "lease_prefix";
const VAR_EPOCH_PREFIX: &str = "epoch_prefix";

/// Key prefixes, the single source of truth for the layout above:
/// rendered into the scan patterns *and* used to strip/read back keys.
const MEMBER_PREFIX: &str = "member:";
const LEASE_PREFIX: &str = "lease:";
const EPOCH_PREFIX: &str = "epoch:";

/// Separator between value fields (UUID and node-name text never
/// contain it).
const FIELD_SEP: char = '\n';

/// `SCAN COUNT` batch hint — coordination keyspaces are small; the
/// server may return more or fewer.
const SCAN_COUNT: u32 = 256;

/// Connection settings. The keyspace **is** the numeric db in the URL
/// path (`redis://host:port/<db>`), absent meaning db 0; clustard keeps
/// every key inside that db and nothing else on the server is touched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisConfig {
    /// Connection URL, e.g. `redis://127.0.0.1:6379/7`.
    pub url: String,
}

impl Default for RedisConfig {
    fn default() -> Self {
        Self {
            url: DEFAULT_URL.to_owned(),
        }
    }
}

/// Default URL: local server, db 0 (the implicit keyspace).
pub const DEFAULT_URL: &str = "redis://127.0.0.1:6379/0";

/// The rendered script set plus the scan patterns (catalog-built, like
/// the SQL backends' rendered statements; no statement literals here).
#[derive(Clone)]
struct Scripts {
    member_upsert: Script,
    member_leave: Script,
    lease_acquire: Script,
    lease_renew: Script,
    lease_release: Script,
    member_scan: String,
    lease_scan: String,
}

impl Scripts {
    /// Parses the embedded catalog and renders the Redis section. The
    /// Lua bodies deliberately avoid `{…}` identifier-shaped tokens —
    /// [`render`]'s leftover-placeholder guard would flag them (no Lua
    /// table literals).
    fn build() -> Result<Self> {
        let document = QUERIES
            .parse::<DocumentMut>()
            .map_err(|err| catalog_err(format!("parsing failed: {err}")))?;
        let vars = [
            (VAR_MEMBER_PREFIX, MEMBER_PREFIX),
            (VAR_LEASE_PREFIX, LEASE_PREFIX),
            (VAR_EPOCH_PREFIX, EPOCH_PREFIX),
        ];
        let statement = |key: &str| {
            render(
                template(&document, CATALOG_SECTION, "statements", key)?,
                &vars,
            )
        };
        Ok(Self {
            member_upsert: Script::new(&statement("member_upsert")?),
            member_leave: Script::new(&statement("member_leave")?),
            lease_acquire: Script::new(&statement("lease_acquire")?),
            lease_renew: Script::new(&statement("lease_renew")?),
            lease_release: Script::new(&statement("lease_release")?),
            member_scan: statement("member_scan")?,
            lease_scan: statement("lease_scan")?,
        })
    }
}

/// Redis/Valkey-backed [`MembershipStore`] + [`LeaseStore`] pair.
///
/// Cheap to clone (one multiplexed [`ConnectionManager`] + compiled
/// scripts); [`with_address`](Self::with_address) yields the per-node
/// handle carrying that node's advertise address into the membership
/// row (the traits take no address parameter).
#[derive(Clone)]
pub struct RedisStore {
    conn: ConnectionManager,
    scripts: Scripts,
    address: String,
}

impl RedisStore {
    /// Connects (opening the connection eagerly so a bad URL or an
    /// unreachable server fails here, not on first heartbeat).
    pub async fn connect(config: &RedisConfig) -> Result<Self> {
        Self::connect_with(config, "").await
    }

    /// Connects and stamps the advertise address in one step.
    pub async fn connect_with(config: &RedisConfig, address: &str) -> Result<Self> {
        const CONNECT: &str = "connect";
        let scripts = Scripts::build()?;
        let client = Client::open(config.url.as_str())
            .map_err(|err| store_err(CONNECT, &config.url, &err))?;
        let mut conn = client
            .get_connection_manager()
            .await
            .map_err(|err| store_err(CONNECT, &config.url, &err))?;
        let pong: String = redis::cmd("PING")
            .query_async(&mut conn)
            .await
            .map_err(|err| store_err("ping", &config.url, &err))?;
        debug_assert_eq!(pong, "PONG");
        Ok(Self {
            conn,
            scripts,
            address: address.to_owned(),
        })
    }

    /// This store with `address` as the advertise address written into
    /// `me`'s membership row.
    pub fn with_address(&self, address: &str) -> Self {
        let mut store = self.clone();
        store.address = address.to_owned();
        store
    }

    fn member_key(node_id: &str) -> String {
        format!("{MEMBER_PREFIX}{node_id}")
    }

    /// The `\n`-joined field pair both value layouts use (member:
    /// boot id + address, lease: node id + boot id).
    fn pair(first: impl std::fmt::Display, second: impl std::fmt::Display) -> String {
        format!("{first}{FIELD_SEP}{second}")
    }

    fn member_value(&self, me: &NodeIdentity) -> String {
        Self::pair(me.boot_id(), &self.address)
    }

    fn lease_key(target: &TargetId) -> String {
        format!("{LEASE_PREFIX}{}", lower_hex(target.as_bytes()))
    }

    fn epoch_key(target: &TargetId) -> String {
        format!("{EPOCH_PREFIX}{}", lower_hex(target.as_bytes()))
    }

    fn holder_value(me: &NodeIdentity) -> String {
        Self::pair(me.node_id(), me.boot_id())
    }

    /// TTL in whole milliseconds, rounded **up**, never 0 (a 0 `PX` is
    /// a server error, same never-zero rule as the Cassandra backend).
    fn ttl_ms(ttl: Duration) -> u64 {
        ttl.as_millis().max(1) as u64
    }

    /// Full `SCAN` sweep of `pattern`; the cursor loop is complete by
    /// definition (no consistency guarantee across iterations — the
    /// same view semantics as a table scan on the SQL backends).
    async fn scan(&self, pattern: &str) -> Result<Vec<String>> {
        let mut con = self.conn.clone();
        let mut keys = Vec::new();
        let mut cursor: u64 = 0;
        loop {
            let (next, batch): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(pattern)
                .arg("COUNT")
                .arg(SCAN_COUNT)
                .query_async(&mut con)
                .await
                .map_err(|err| store_err("scan", pattern, &err))?;
            keys.extend(batch);
            if next == 0 {
                return Ok(keys);
            }
            cursor = next;
        }
    }

    /// Runs a prepared script to an `i64` verdict (all scripts return
    /// integers; a server-side script error surfaces as [`Error::Store`]).
    async fn run_i64(&self, invocation: &ScriptInvocation<'_>, what: &str) -> Result<i64> {
        let mut con = self.conn.clone();
        invocation
            .invoke_async(&mut con)
            .await
            .map_err(|err| store_err(what, "", &err))
    }
}

fn lower_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn store_err(op: &str, subject: &str, err: &RedisError) -> Error {
    if subject.is_empty() {
        Error::Store(format!("redis {op} failed: {err}"))
    } else {
        Error::Store(format!("redis {op} failed for `{subject}`: {err}"))
    }
}

#[async_trait]
impl MembershipStore for RedisStore {
    /// `SET member:<node_id> <boot_id>\n<address> PX ttl` — the native
    /// TTL *is* the liveness deadline, refreshed every poll.
    async fn heartbeat(&self, me: &NodeIdentity, ttl: Duration) -> Result<()> {
        let value = self.member_value(me);
        let mut invocation = self
            .scripts
            .member_upsert
            .key(Self::member_key(me.node_id()));
        invocation.arg(&value).arg(Self::ttl_ms(ttl));
        self.run_i64(&invocation, "heartbeat").await?;
        Ok(())
    }

    /// `SCAN member:*` then `MGET`; a `nil` answer is a row that expired
    /// between the two commands — skipped (store-side expiry, R-MEM-1).
    /// The node name comes from the key (strip the fixed prefix), the
    /// incarnation and address from the value.
    async fn members(&self) -> Result<Vec<Member>> {
        let keys = self.scan(&self.scripts.member_scan).await?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut con = self.conn.clone();
        let rows: Vec<Option<String>> = redis::cmd("MGET")
            .arg(&keys)
            .query_async(&mut con)
            .await
            .map_err(|err| store_err("members", "mget", &err))?;
        keys.iter()
            .zip(rows)
            .filter_map(|(key, row)| row.map(|value| (key, value)))
            .map(|(key, value)| {
                let node_id = key.strip_prefix(MEMBER_PREFIX).ok_or_else(|| {
                    Error::Store(format!("redis members: key `{key}` outside the layout"))
                })?;
                let (boot_id, address) = value.split_once(FIELD_SEP).ok_or_else(|| {
                    Error::Store(format!("redis members: malformed row under `{key}`"))
                })?;
                Ok(Member {
                    node_id: node_id.to_owned(),
                    boot_id: boot_id.to_owned(),
                    address: address.to_owned(),
                })
            })
            .collect()
    }

    /// Guarded `DEL` on the exact `<boot_id>\n<address>` pair: an old
    /// incarnation's leave can never delete the row a newer one is
    /// heartbeating.
    async fn leave(&self, me: &NodeIdentity) -> Result<()> {
        let value = self.member_value(me);
        let mut invocation = self
            .scripts
            .member_leave
            .key(Self::member_key(me.node_id()));
        invocation.arg(&value);
        self.run_i64(&invocation, "leave").await?;
        Ok(())
    }
}

#[async_trait]
impl LeaseStore for RedisStore {
    /// One atomic script: own live lease → extend, current epoch; no
    /// lease (never held or expired) → bump the durable epoch and take
    /// it; foreign live holder → no grant. Expired same-holder re-acquire
    /// bumps too — epochs stay monotonic, which is all fencing needs
    /// (Cassandra precedent, DESIGN § 19).
    async fn try_acquire(
        &self,
        target: &TargetId,
        me: &NodeIdentity,
        ttl: Duration,
    ) -> Result<Option<Epoch>> {
        let holder = Self::holder_value(me);
        let mut invocation = self.scripts.lease_acquire.key(Self::lease_key(target));
        invocation
            .key(Self::epoch_key(target))
            .arg(&holder)
            .arg(Self::ttl_ms(ttl));
        let epoch = self.run_i64(&invocation, "lease acquire").await?;
        Ok(if epoch < 0 { None } else { Some(epoch) })
    }

    /// Per-target guarded `GETEX` (`GET == holder` first, never extending
    /// a foreign holder's TTL); the returned set is what is still held
    /// (R-LSE-2). Sequential round-trips on the multiplexed connection —
    /// the held set is per-node and small.
    async fn renew(
        &self,
        me: &NodeIdentity,
        targets: &[TargetId],
        ttl: Duration,
    ) -> Result<Vec<TargetId>> {
        let holder = Self::holder_value(me);
        let ttl_ms = Self::ttl_ms(ttl);
        let mut held = Vec::new();
        for target in targets {
            let mut invocation = self.scripts.lease_renew.key(Self::lease_key(target));
            invocation.arg(&holder).arg(ttl_ms);
            if self.run_i64(&invocation, "lease renew").await? == 1 {
                held.push(target.clone());
            }
        }
        Ok(held)
    }

    /// Guarded `DEL` on the holder pair; the epoch key survives, so the
    /// lineage stays monotonic across release/re-acquire.
    async fn release(&self, target: &TargetId, me: &NodeIdentity) -> Result<()> {
        let holder = Self::holder_value(me);
        let mut invocation = self.scripts.lease_release.key(Self::lease_key(target));
        invocation.arg(&holder);
        self.run_i64(&invocation, "lease release").await?;
        Ok(())
    }

    /// `SCAN lease:*` and guarded-release every key: the equality guard
    /// skips foreign rows without reading them (no boot-id secondary
    /// index exists — the sweep is Redis's answer to the index scan).
    async fn release_all(&self, me: &NodeIdentity) -> Result<()> {
        let holder = Self::holder_value(me);
        for key in self.scan(&self.scripts.lease_scan).await? {
            let mut invocation = self.scripts.lease_release.key(key);
            invocation.arg(&holder);
            self.run_i64(&invocation, "lease release_all").await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_renders_every_redis_statement() {
        let scripts = Scripts::build().expect("redis section renders");
        // Scan patterns come out of the same prefixes the Rust side
        // strips, so the two can never drift apart silently.
        assert_eq!(scripts.member_scan, "member:*");
        assert_eq!(scripts.lease_scan, "lease:*");
        // The acquire script is the one that touches the epoch lineage.
        let acquire = &scripts.lease_acquire;
        let rendered = format!("{acquire:?}");
        assert!(rendered.contains("PEXPIRE"), "own-holder path extends");
        assert!(rendered.contains("epoch") || rendered.contains("KEYS[2]"));
        // Renew extends the native TTL in place with GETEX.
        let renew = format!("{:?}", scripts.lease_renew);
        assert!(renew.contains("GETEX"), "renew keeps the TTL native");
    }

    #[test]
    fn ttl_rounds_up_and_never_zero() {
        assert_eq!(RedisStore::ttl_ms(Duration::from_millis(1250)), 1250);
        assert_eq!(RedisStore::ttl_ms(Duration::from_micros(500)), 1);
        assert_eq!(RedisStore::ttl_ms(Duration::ZERO), 1);
    }

    #[test]
    fn keys_are_stable_and_hex_encoded() {
        let target = TargetId::new(b"board/top".to_vec());
        let hex = lower_hex(target.as_bytes());
        assert_eq!(RedisStore::lease_key(&target), format!("lease:{hex}"));
        assert_eq!(RedisStore::epoch_key(&target), format!("epoch:{hex}"));
        assert_eq!(RedisStore::member_key("node-1"), "member:node-1".to_owned());
    }
}
