//! Scenario code shared by the fabric integration suites
//! (`fabric_single_node.rs`, `fabric_postgres.rs`): the ping listeners /
//! pingers and the round-robin token ring, reproducing the behavior of
//! the `benchmark` example's `ping` and `roundrobin` subcommands
//! (`examples/benchmark/`) without the CLI and stdout table — here the
//! counters feed assertions instead. Kept deliberately independent of the
//! example so the suites test the semantics, not the harness.

#![allow(dead_code)] // each suite uses a subset of the scenarios

use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use clustard::{
    Client, ClusterNode, Config, EphemeralTarget, Factory, LeaseStore, MembershipStore, MsgCtx,
    NodeIdentity, Target, TargetId,
};
use rand::{RngExt as _, SeedableRng as _};

/// The ask payload the listeners answer to, and the answer.
pub const PING_BYTES: &[u8] = b"ping";
pub const PONG_BYTES: &[u8] = b"pong";
/// Listener id prefix: listener `n` is `pingee{n}` (distinct from the
/// [`PING_BYTES`] payload word).
pub const LISTENER_PREFIX: &str = "pingee";
/// Named pinger id prefix: pinger `m` sends as `pinger{m}`.
pub const PINGER_PREFIX: &str = "pinger";
/// The token payload word: a ring token is `hello {seq}`.
pub const HELLO: &str = "hello";
/// Ring target id prefix: target `n` is `roundrobin{n}`.
pub const TARGET_PREFIX: &str = "roundrobin";

/// Listener id `pingee{index}`.
pub fn ping_target(index: usize) -> TargetId {
    TargetId::new(format!("{LISTENER_PREFIX}{index}").into_bytes())
}

/// Named pinger id `pinger{index}` — claimed by view placement (R-ID-4).
pub fn pinger_target(index: usize) -> TargetId {
    TargetId::new(format!("{PINGER_PREFIX}{index}").into_bytes())
}

/// Ring target id `roundrobin{index}`.
pub fn roundrobin_target(index: usize) -> TargetId {
    TargetId::new(format!("{TARGET_PREFIX}{index}").into_bytes())
}

/// Wire form of token `hello {seq}`.
pub fn hello_payload(seq: u64) -> Vec<u8> {
    format!("{HELLO} {seq}").into_bytes()
}

/// Parse a received token: `hello {seq}` → `Some(seq)`.
pub fn parse_seq(payload: &[u8]) -> Option<u64> {
    let text = std::str::from_utf8(payload).ok()?;
    text.strip_prefix(HELLO)?.strip_prefix(' ')?.parse().ok()
}

/// Test tunables: fast poll so views converge quickly; ask/activation
/// pair as the example derives it (`§ 12` validation).
pub fn test_config() -> Config {
    let ask_timeout = Duration::from_secs(3);
    Config {
        poll_interval: Duration::from_millis(200),
        ask_timeout,
        activation_timeout: (ask_timeout / 2).min(Duration::from_secs(1)),
        ..Config::default()
    }
}

/// Run until every node's view holds `want` members (the cluster formed);
/// panics after `budget`.
pub async fn wait_for_cluster(nodes: &[Arc<ClusterNode>], want: usize, budget: Duration) {
    let started = std::time::Instant::now();
    loop {
        let sizes = view_sizes(nodes).await;
        if sizes.iter().all(|n| *n == want) {
            return;
        }
        assert!(
            started.elapsed() < budget,
            "cluster of {want} did not form in {budget:?}, views are {sizes:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// View sizes of all nodes (awaited sequentially; views update on the
/// poll loop, so order does not matter).
async fn view_sizes(nodes: &[Arc<ClusterNode>]) -> Vec<usize> {
    let mut sizes = Vec::with_capacity(nodes.len());
    for node in nodes {
        sizes.push(node.view().await.len());
    }
    sizes
}

/// Start one fabric node around an already-connected store: `addr` goes
/// to the builder (the TCP peer listener it binds right after) and was
/// the store's advertise address, so peers dial the real port.
pub async fn build_node<S: MembershipStore + LeaseStore + 'static>(
    store: Arc<S>,
    name: &str,
    addr: String,
    factory: Arc<dyn Factory>,
) -> Arc<ClusterNode> {
    build_node_with_config(store, name, addr, factory, test_config()).await
}

/// [`build_node`] with an explicit per-node `config` (the memory-store
/// churn tests stagger `poll_interval` to hold one node's view stale
/// while another refreshes).
pub async fn build_node_with_config<S: MembershipStore + LeaseStore + 'static>(
    store: Arc<S>,
    name: &str,
    addr: String,
    factory: Arc<dyn Factory>,
    config: Config,
) -> Arc<ClusterNode> {
    let membership: Arc<dyn MembershipStore> = store.clone();
    let leases: Arc<dyn LeaseStore> = store;
    ClusterNode::builder()
        .identity(NodeIdentity::new(name))
        .advertise_addr(addr)
        .stores(membership, leases)
        .factory(factory)
        .config(config)
        .start()
        .await
        .expect("node start")
}

/// The node whose current view hosts `target` — a node may only send as
/// a `from` its view places on it (R-ID-4), so pingers and the kick run
/// here, not arbitrarily.
pub async fn host_of(nodes: &[Arc<ClusterNode>], target: &TargetId) -> Arc<ClusterNode> {
    for node in nodes {
        let view = node.view().await;
        if let Some(owner) = view.owner(target)
            && owner.node_id == node.identity().node_id()
        {
            return Arc::clone(node);
        }
    }
    panic!(
        "no node of {:?} places {target:?} on itself",
        nodes
            .iter()
            .map(|n| n.identity().node_id())
            .collect::<Vec<_>>()
    )
}

// ---------------------------------------------------------------------------
// ping scenario (example: `benchmark ping`)
// ---------------------------------------------------------------------------

/// Create-or-refuse factory: activates exactly `pingee0`..`pingee{N-1}` and
/// refuses every other shape (DESIGN § 3.1 — ephemeral and foreign ids
/// must not create listener state). `pingerX` is refused on purpose: a
/// pinger is send-only; replies correlate in the requester's pending-ask
/// table and never dispatch to a mailbox.
pub struct PingFactory {
    pub listeners: usize,
}

#[async_trait::async_trait]
impl Factory for PingFactory {
    async fn activate(&self, target: TargetId) -> Option<Arc<dyn Target>> {
        let name = std::str::from_utf8(target.as_bytes()).ok()?;
        let index: usize = name.strip_prefix(LISTENER_PREFIX)?.parse().ok()?;
        if index >= self.listeners {
            return None;
        }
        Some(Arc::new(PingListener {
            name: name.to_owned(),
            handled: AtomicU64::new(0),
        }))
    }
}

/// One named ping listener: asks with `ping` get `pong`; anything else is
/// an application-level error reply.
struct PingListener {
    name: String,
    handled: AtomicU64,
}

#[async_trait::async_trait]
impl Target for PingListener {
    async fn tell(self: Arc<Self>, _ctx: MsgCtx, _payload: Vec<u8>) {
        self.handled.fetch_add(1, Ordering::Relaxed);
    }

    async fn ask(self: Arc<Self>, _ctx: MsgCtx, payload: Vec<u8>) -> Result<Vec<u8>, Vec<u8>> {
        if payload == PING_BYTES {
            self.handled.fetch_add(1, Ordering::Relaxed);
            Ok(PONG_BYTES.to_vec())
        } else {
            Err(format!("{}: expected ping", self.name).into_bytes())
        }
    }
}

/// Run-wide ping counters: `sent` is the shared ticket dispenser *and*
/// the completion count (a pinger takes ticket `seq`, sends, and stops
/// once `seq >= count` — the same induction as the example).
pub struct PingStats {
    sent: AtomicU64,
    failed: AtomicU64,
}

impl PingStats {
    pub fn new() -> Self {
        Self {
            sent: AtomicU64::new(0),
            failed: AtomicU64::new(0),
        }
    }

    /// Pings attempted (capped at the run's count).
    pub fn sent(&self, count: u64) -> u64 {
        self.sent.load(Ordering::Relaxed).min(count)
    }

    pub fn failed(&self) -> u64 {
        self.failed.load(Ordering::Relaxed)
    }

    fn fail(&self) {
        self.failed.fetch_add(1, Ordering::Relaxed);
    }
}

/// One pinger: ping a random listener per tick until the shared `count`
/// is consumed by the pool of pingers. Every ask must come back `pong`:
/// a wrong or missing reply is a failure the test asserts on. `seed`
/// pins the listener choice sequence (deterministic SmallRng, owner
/// testing convention).
pub async fn run_pinger(
    node: Arc<ClusterNode>,
    from: TargetId,
    listeners: usize,
    count: u64,
    timeout: Duration,
    seed: u64,
    stats: Arc<PingStats>,
) {
    let client = node.client();
    let mut rng = rand::rngs::SmallRng::seed_from_u64(seed);
    loop {
        let seq = stats.sent.fetch_add(1, Ordering::SeqCst);
        if seq >= count {
            break;
        }
        let target_index: usize = rng.random_range(0..listeners);
        match client
            .ask_with(&from, ping_target(target_index), PING_BYTES.to_vec())
            .timeout(timeout)
            .await
        {
            Ok(pong) if pong == PONG_BYTES => {}
            Ok(other) => {
                tracing::error!(seq, ?other, from = ?from, "unexpected reply");
                stats.fail();
            }
            Err(err) => {
                tracing::error!(seq, %err, from = ?from, target_index, "no pong");
                stats.fail();
            }
        }
    }
}

/// The `from` identity a pinger sends as: the built named id, or an
/// allocated ephemeral reply id held (RAII) for the whole run (§ 3.1).
/// Dropping the handle unregisters the id, so it lives with the task.
pub struct Pinger {
    pub from: TargetId,
    _reply: Option<EphemeralTarget>,
}

/// A named pinger id (`pinger{index}`).
pub fn named_pinger(index: usize) -> Pinger {
    Pinger {
        from: pinger_target(index),
        _reply: None,
    }
}

/// An ephemeral pinger: reply id allocated on `node`, guaranteed to be
/// placed on it.
pub async fn ephemeral_pinger(node: &Arc<ClusterNode>) -> Pinger {
    let reply = node.allocate().await.expect("ephemeral allocate");
    Pinger {
        from: reply.id.clone(),
        _reply: Some(reply),
    }
}

// ---------------------------------------------------------------------------
// roundrobin scenario (example: `benchmark roundrobin`)
// ---------------------------------------------------------------------------

/// Ring state shared by every relay on every node: the run parameters,
/// the summary counters and the completion signal. Tokens are counted
/// **on arrival** at their relay, not on send-Ack: the completion notify
/// fires from the last arrival, so an Ack-side counter would race (the
/// sender's `Ok` continuation can run after the harness wakes). Delivery
/// is at-least-once, so the counter clamps at K. `Notify` stores the
/// permit, so a ring that finishes before the harness waits is not lost.
pub struct RingRun {
    /// N — the ring length, `(index + 1) % targets` wraps the relay.
    pub targets: usize,
    /// K — the send cap; send numbers run `0..K`.
    pub count: u64,
    delivered: AtomicU64,
    failed: AtomicU64,
    done: tokio::sync::Notify,
}

impl RingRun {
    pub fn new(targets: usize, count: u64) -> Self {
        Self {
            targets,
            count,
            delivered: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            done: tokio::sync::Notify::new(),
        }
    }

    /// Tokens delivered to a relay (kick's token included), capped at K.
    pub fn delivered(&self) -> u64 {
        self.delivered.load(Ordering::Relaxed).min(self.count)
    }

    pub fn failed(&self) -> u64 {
        self.failed.load(Ordering::Relaxed)
    }

    fn arrive(&self) {
        self.delivered.fetch_add(1, Ordering::SeqCst);
    }

    /// Record a failure and end the run: the single token is gone, so
    /// waiting on `done` would only hit the deadline.
    fn fail(&self) {
        self.failed.fetch_add(1, Ordering::Relaxed);
        self.done.notify_one();
    }

    /// Wait for the ring to finish (or break). True when the last token
    /// arrived without any hop failing.
    pub async fn finished(&self, deadline: Duration) -> bool {
        if tokio::time::timeout(deadline, self.done.notified())
            .await
            .is_err()
        {
            self.failed.fetch_add(1, Ordering::Relaxed);
        }
        self.failed() == 0 && self.delivered() >= self.count
    }
}

/// Create-or-refuse factory for one node: activates exactly
/// `roundrobin0`..`roundrobin{N-1}` and refuses every other shape. The
/// `client` slot is filled once this node is started — relays can only
/// send after activation, and activation is caused by the first token,
/// which cannot arrive before the kick; the slot is per-factory (per
/// node), so a relay always sends over its own node's client.
pub struct RingFactory {
    run: Arc<RingRun>,
    client: Arc<OnceLock<Arc<Client>>>,
}

impl RingFactory {
    pub fn new(run: Arc<RingRun>) -> Self {
        Self {
            run,
            client: Arc::new(OnceLock::new()),
        }
    }

    /// Attach `node`'s client for relays activated by this factory.
    pub fn attach(&self, node: &Arc<ClusterNode>) {
        self.client.set(node.client()).ok();
    }
}

#[async_trait::async_trait]
impl Factory for RingFactory {
    async fn activate(&self, target: TargetId) -> Option<Arc<dyn Target>> {
        let name = std::str::from_utf8(target.as_bytes()).ok()?;
        let index: usize = name.strip_prefix(TARGET_PREFIX)?.parse().ok()?;
        if index >= self.run.targets {
            return None;
        }
        Some(Arc::new(Relay {
            index,
            id: target,
            run: Arc::clone(&self.run),
            client: Arc::clone(&self.client),
        }))
    }
}

/// One ring relay: on `hello {seq}` it tells `hello {seq+1}` to
/// `(index + 1) % N`, sending **as** the target that received the token
/// (its view placement hosts it here, R-ID-4). The last send completes
/// the run instead of relaying.
struct Relay {
    index: usize,
    id: TargetId,
    run: Arc<RingRun>,
    client: Arc<OnceLock<Arc<Client>>>,
}

#[async_trait::async_trait]
impl Target for Relay {
    async fn tell(self: Arc<Self>, _ctx: MsgCtx, payload: Vec<u8>) {
        let Some(seq) = parse_seq(&payload) else {
            self.run.fail();
            return;
        };
        // Count on arrival (see `RingRun`): this relay got the token, the
        // hop is done regardless of when the sender observes its Ack.
        self.run.arrive();
        if seq + 1 >= self.run.count {
            // Last token delivered: the ring ran K sends to completion.
            self.run.done.notify_one();
            return;
        }
        let Some(client) = self.client.get() else {
            self.run.fail();
            return;
        };
        let next = (self.index + 1) % self.run.targets;
        let next_seq = seq + 1;
        match client
            .tell(&self.id, roundrobin_target(next), hello_payload(next_seq))
            .await
        {
            Ok(()) => {
                tracing::debug!(next_seq, from = self.index, to = next, "token acked");
            }
            Err(err) => {
                tracing::error!(%err, next_seq, from = self.index, to = next, "no Ack");
                self.run.fail();
            }
        }
    }

    async fn ask(self: Arc<Self>, _ctx: MsgCtx, _payload: Vec<u8>) -> Result<Vec<u8>, Vec<u8>> {
        // The ring is tell-only; an ask is foreign traffic.
        Err(b"send-only relay".to_vec())
    }
}

/// Kick the ring: send 0, `roundrobin0` → `roundrobin{1 % N}`. Must run
/// on the node whose view places `roundrobin0` here (the `from` party is
/// checked, R-ID-4). The token counts as delivered at its receiving
/// relay, so the kick itself only asserts the Ack.
pub async fn kick(node: &Arc<ClusterNode>, run: &RingRun) -> bool {
    let next = 1 % run.targets;
    match node
        .client()
        .tell(
            &roundrobin_target(0),
            roundrobin_target(next),
            hello_payload(0),
        )
        .await
    {
        Ok(()) => true,
        Err(err) => {
            tracing::error!(%err, "kick failed");
            run.failed.fetch_add(1, Ordering::Relaxed);
            false
        }
    }
}

// ---------------------------------------------------------------------------
// exclusive-lease scenarios (DESIGN § 10)
// ---------------------------------------------------------------------------

/// Id prefix of the epoch-probe targets.
pub const EPOCH_PREFIX: &str = "epoch-";

/// Epoch-probe target `epoch-{name}`: its ask answer is the payload plus
/// one **marker byte** — the `MsgCtx::epoch` the delivering activation
/// granted (`0` = no lease epoch, § 10).
pub fn epoch_target(name: &str) -> TargetId {
    TargetId::new(format!("{EPOCH_PREFIX}{name}").into_bytes())
}

/// Create-or-refuse factory for the [`epoch_target`] shape only; every
/// other id is refused (§ 3.1 framing discipline).
pub struct EpochFactory;

#[async_trait::async_trait]
impl Factory for EpochFactory {
    async fn activate(&self, target: TargetId) -> Option<Arc<dyn Target>> {
        std::str::from_utf8(target.as_bytes())
            .ok()?
            .starts_with(EPOCH_PREFIX)
            .then(|| Arc::new(EpochTarget) as Arc<dyn Target>)
    }
}

struct EpochTarget;

#[async_trait::async_trait]
impl Target for EpochTarget {
    async fn tell(self: Arc<Self>, _ctx: MsgCtx, _payload: Vec<u8>) {}

    async fn ask(self: Arc<Self>, ctx: MsgCtx, mut payload: Vec<u8>) -> Result<Vec<u8>, Vec<u8>> {
        payload.push(ctx.epoch.map(|epoch| epoch as u8).unwrap_or(0));
        Ok(payload)
    }
}

// ---------------------------------------------------------------------------
// live Postgres helpers (backend store suite + three-node fabric suite;
// both skip — pass — unless `CLUSTARD_POSTGRES_TEST=1`)
// ---------------------------------------------------------------------------

/// Reserve an ephemeral loopback TCP port: bind `:0`, read the port,
/// release. The caller binds it for a node's peer listener right
/// after (the membership row must carry the *real* port — `:0` would
/// never be dialable by peers).
pub async fn reserve_port() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve a loopback port");
    listener.local_addr().expect("local addr").port()
}

/// Live-suite plumbing: env-gated dsn, unique fresh schemas, teardown and
/// loopback port reservation. `CLUSTARD_POSTGRES_{HOST,PORT,DB,USER,
/// PASSWORD}` override the dev defaults (`127.0.0.1:15432`, db/user/
/// password `rnkr` — the rnkr-rs compose instance, cluster data
/// expendable).
#[cfg(feature = "postgres")]
pub mod pg {
    use std::{
        sync::atomic::{AtomicU64, Ordering},
        time::{SystemTime, UNIX_EPOCH},
    };

    use clustard::{ClusterSchema, PostgresStore};

    /// Per-test unique schema counter (pid + clock + counter,
    /// collision-free even across two test processes).
    static SEQ: AtomicU64 = AtomicU64::new(0);

    /// The store dsn from the env defaults, or `None` (skip) without
    /// `CLUSTARD_POSTGRES_TEST`.
    pub fn test_dsn() -> Option<String> {
        if std::env::var_os("CLUSTARD_POSTGRES_TEST").is_none() {
            eprintln!("skipping: set CLUSTARD_POSTGRES_TEST=1 to run against a live PostgreSQL");
            return None;
        }
        let var =
            |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.to_string());
        Some(format!(
            "host={} port={} dbname={} user={} password={}",
            var("CLUSTARD_POSTGRES_HOST", "127.0.0.1"),
            var("CLUSTARD_POSTGRES_PORT", "15432"),
            var("CLUSTARD_POSTGRES_DB", "rnkr"),
            var("CLUSTARD_POSTGRES_USER", "rnkr"),
            var("CLUSTARD_POSTGRES_PASSWORD", "rnkr"),
        ))
    }

    /// A schema name unique to this test run (`clustard_test_<pid>_<nanos>_<n>`,
    /// valid per the store's identifier rule).
    pub fn fresh_schema() -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        format!(
            "clustard_test_{}_{nanos}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        )
    }

    /// A store connected over `schema` (auto-creating it; the address is
    /// stamped into this node's membership row).
    pub async fn connect_store(dsn: &str, schema: &str, address: &str) -> PostgresStore {
        PostgresStore::connect(
            dsn,
            ClusterSchema {
                schema: schema.to_string(),
                prefix: None,
            },
            address,
        )
        .await
        .expect("connect + ddl")
    }

    /// Cleanup via a raw driver connection (the store owns its pool and
    /// exposes no DDL surface).
    pub async fn drop_schema(dsn: &str, schema: &str) {
        let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect for cleanup");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"), &[])
            .await
            .expect("drop test schema");
    }
}

// ---------------------------------------------------------------------------
// live Cassandra helpers (backend store suite + three-node fabric suite;
// both skip — pass — unless `CLUSTARD_CASSANDRA_TEST=1`)
// ---------------------------------------------------------------------------

/// Live-suite plumbing: env-gated contact point, unique fresh keyspaces
/// and teardown. `CLUSTARD_CASSANDRA_{HOST,PORT}` override the dev
/// default (`127.0.0.1:9042`, the workspace-local Cassandra 5.0.x; its
/// data is expendable). Cassandra TTLs are whole seconds, so the suites'
/// short-TTL sleeps budget for the one-second floor.
#[cfg(feature = "cassandra")]
pub mod cassandra {
    use std::{
        sync::atomic::{AtomicU64, Ordering},
        time::{SystemTime, UNIX_EPOCH},
    };

    use clustard::{CassandraConfig, CassandraStore};

    /// Per-test unique keyspace counter (pid + clock + counter,
    /// collision-free even across two test processes).
    static SEQ: AtomicU64 = AtomicU64::new(0);

    /// The contact point from the env defaults, or `None` (skip) without
    /// `CLUSTARD_CASSANDRA_TEST`.
    pub fn test_contact_point() -> Option<String> {
        if std::env::var_os("CLUSTARD_CASSANDRA_TEST").is_none() {
            eprintln!(
                "skipping: set CLUSTARD_CASSANDRA_TEST=1 to run against a live Cassandra \
                 (CLUSTARD_CASSANDRA_HOST/PORT override 127.0.0.1:9042)"
            );
            return None;
        }
        let var =
            |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.to_string());
        Some(format!(
            "{}:{}",
            var("CLUSTARD_CASSANDRA_HOST", "127.0.0.1"),
            var("CLUSTARD_CASSANDRA_PORT", "9042"),
        ))
    }

    /// A keyspace name unique to this test run (`clustard_test_<pid>_<nanos>_<n>`,
    /// valid per the store's identifier rule).
    pub fn fresh_keyspace() -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        format!(
            "clustard_test_{}_{nanos}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        )
    }

    /// A store connected over `keyspace` (auto-creating it; the address
    /// is stamped into this node's membership row).
    pub async fn connect_store(
        contact_point: &str,
        keyspace: &str,
        address: &str,
    ) -> CassandraStore {
        CassandraStore::connect(
            CassandraConfig {
                contact_points: vec![contact_point.to_string()],
                keyspace: keyspace.to_string(),
                prefix: None,
                replication_factor: 1,
            },
            address,
        )
        .await
        .expect("connect + ddl")
    }

    /// Teardown via a raw driver session (the store owns its session and
    /// exposes no DDL surface).
    pub async fn drop_keyspace(contact_point: &str, keyspace: &str) {
        let session = scylla::client::session_builder::SessionBuilder::new()
            .known_node(contact_point)
            .build()
            .await
            .expect("connect for cleanup");
        session
            .query_unpaged(format!("DROP KEYSPACE IF EXISTS {keyspace}"), ())
            .await
            .expect("drop test keyspace");
    }
}

// ---------------------------------------------------------------------------
// live Redis/Valkey helpers (backend store suite + three-node fabric suite;
// both skip — pass — unless `CLUSTARD_REDIS_TEST=1`)
// ---------------------------------------------------------------------------

/// Live-suite plumbing: env-gated server URL and a fresh **db** per test
/// (the numeric db in the URL *is* the keyspace — nothing else on the
/// server is touched). `CLUSTARD_REDIS_{HOST,PORT}` override the dev
/// default (`127.0.0.1:6379`, the local `clustard-valkey` container; its
/// data is expendable).
///
/// Each test takes the next db from its suite's block: the store suite
/// uses `base = 1`, the fabric suite `base = 17` — disjoint, so the two
/// test binaries running in parallel never share a keyspace, and db 0
/// (the implicit one) stays untouched. The dev server must therefore run
/// with `--databases 32` or more.
#[cfg(feature = "redis")]
pub mod redis {
    use std::sync::atomic::{AtomicU64, Ordering};

    use clustard::{RedisConfig, RedisStore};

    /// Per-test db counter within this test binary (suites keep disjoint
    /// bases; each suite has fewer tests than its block has dbs).
    static SEQ: AtomicU64 = AtomicU64::new(0);

    /// `host:port` from the env defaults, or `None` (skip) without
    /// `CLUSTARD_REDIS_TEST`.
    pub fn test_server() -> Option<String> {
        if std::env::var_os("CLUSTARD_REDIS_TEST").is_none() {
            eprintln!(
                "skipping: set CLUSTARD_REDIS_TEST=1 to run against a live Redis/Valkey \
                 (CLUSTARD_REDIS_HOST/PORT override 127.0.0.1:6379)"
            );
            return None;
        }
        let var =
            |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.to_string());
        Some(format!(
            "{}:{}",
            var("CLUSTARD_REDIS_HOST", "127.0.0.1"),
            var("CLUSTARD_REDIS_PORT", "6379"),
        ))
    }

    /// A db number unique within this binary (`base + counter`); the
    /// suite blocks and the server's `--databases 32` keep it in range.
    pub fn fresh_db(base: u8) -> u8 {
        let db = base + SEQ.fetch_add(1, Ordering::Relaxed) as u8;
        assert!(
            db < 32,
            "test db {db} out of range — start the server with --databases 32"
        );
        db
    }

    /// The URL selecting db `db` on `server` — the numeric db *is* the
    /// keyspace (DESIGN § 20).
    fn db_url(server: &str, db: u8) -> String {
        format!("redis://{server}/{db}")
    }

    /// A store connected over `db` (flushed up front so the test owns a
    /// clean keyspace; the address is stamped into this node's
    /// membership row).
    pub async fn connect_store(server: &str, db: u8, address: &str) -> RedisStore {
        let store = RedisStore::connect_with(
            &RedisConfig {
                url: db_url(server, db),
            },
            address,
        )
        .await
        .expect("connect");
        flush_db(server, db).await;
        store
    }

    /// Teardown via a raw driver connection (the store owns its
    /// connection and exposes no keyspace-management surface).
    pub async fn flush_db(server: &str, db: u8) {
        let client = redis::Client::open(db_url(server, db)).expect("open url");
        let mut con = client.get_connection_manager().await.expect("cleanup conn");
        let _: () = redis::cmd("FLUSHDB")
            .query_async(&mut con)
            .await
            .expect("flush test db");
    }
}
