//! The cluster harness shared by every `benchmark` subcommand: backend
//! selection ([`Backend`] + [`ClusterOpts`]) and the start/teardown of
//! one or many [`ClusterNode`]s in this process ([`Cluster`]).
//!
//! `stub` (the default) is the original spike mode: the [`StubStore`]
//! pair on the in-process loopback carrier, exactly one node. Every
//! other backend runs the same node code against a shared coordination
//! store over real loopback TCP: [`MemoryStore`] (feature `test-util`,
//! one in-process table set), [`PostgresStore`], [`CassandraStore`] and
//! [`RedisStore`] (live database, fresh schema/keyspace/db per run,
//! dropped or flushed at teardown).
//! Each node reserves a loopback port and hands the same address to the
//! store (stamped into the membership row — `heartbeat` carries no
//! address) and the builder (the TCP peer listener it binds right
//! after), so peers dial the real bound port: the `tests/fabric_*.rs`
//! startup pattern. Nodes come up sequentially (the shared-schema DDL
//! must not race) and [`Cluster::start`] waits until every view holds
//! every member before a subcommand starts traffic.

use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use clap::{Args, ValueEnum};
use clustard::{
    CassandraConfig, CassandraStore, ClusterNode, ClusterSchema, Config, Factory, LeaseStore,
    MembershipStore, MemoryStore, NodeIdentity, PostgresStore, RedisConfig, RedisStore, StubStore,
    TargetId,
};

/// The address the single stub node stamps into its membership row;
/// the loopback carrier ignores it.
const LOOPBACK_ADDR: &str = "loopback";

/// Dev-instance ports: the rnkr-rs compose mapping for Postgres, the
/// workspace-local Cassandra for the CQL port, the local Valkey/Redis
/// container for the Redis port.
const DEFAULT_POSTGRES_PORT: u16 = 15432;
const DEFAULT_CASSANDRA_PORT: u16 = 9042;
const DEFAULT_REDIS_PORT: u16 = 6379;

/// Dev database name/user/password for the postgresql backend (the
/// rnkr-rs compose instance; its cluster data is expendable).
const DEV_DB: &str = "rnkr";

/// The db the `redis` benchmark run occupies (flushed before the run and
/// at teardown). The db *is* the namespace (DESIGN § 20); 15 exists on
/// any server at the stock `--databases 16` and is disjoint from the
/// test-suite blocks of `tests/common::redis` (store 1–16, fabric 17–32,
/// which additionally require `--databases 32`).
const BENCHMARK_DB: u8 = 15;

/// Coordination backend for a benchmark run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub(super) enum Backend {
    /// single node: stub stores + the in-process loopback carrier
    #[default]
    Stub,
    /// shared in-process store pair, nodes over loopback TCP
    Memory,
    /// live PostgreSQL, nodes over loopback TCP
    #[value(alias = "postgres")]
    Postgresql,
    /// live Cassandra, nodes over loopback TCP
    Cassandra,
    /// live Redis/Valkey, nodes over loopback TCP
    Redis,
}

impl std::fmt::Display for Backend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Stub => "stub",
            Self::Memory => "memory",
            Self::Postgresql => "postgresql",
            Self::Cassandra => "cassandra",
            Self::Redis => "redis",
        })
    }
}

/// Options shared by every subcommand (`#[command(flatten)]`): backend
/// selection, node count and the live-backend connection settings. The
/// `--db-*` flags are used by the `postgresql` backend only; the
/// `cassandra` and `redis` backends take the host/port from the dev
/// defaults and occupy a fresh keyspace / flushed db per run.
#[derive(Args, Debug)]
pub(super) struct ClusterOpts {
    /// coordination backend: stub (single node, loopback carrier),
    /// memory (shared in-process tables), postgresql, cassandra, redis
    #[arg(long, value_enum, default_value_t)]
    pub(super) backend: Backend,

    /// number of cluster nodes in this process (default: 1 for stub —
    /// the only value it allows — 3 otherwise)
    #[arg(long, value_name = "N")]
    pub(super) nodes: Option<usize>,

    /// database host for the postgresql/cassandra/redis backends
    #[arg(long, value_name = "HOST", default_value = "127.0.0.1")]
    pub(super) db_host: String,

    /// database port for the postgresql/cassandra/redis backends
    /// (default: 15432 postgresql, 9042 cassandra, 6379 redis — the
    /// dev instances)
    #[arg(long, value_name = "PORT")]
    pub(super) db_port: Option<u16>,

    /// database name for the postgresql backend (each run creates and
    /// drops its own fresh schema in it)
    #[arg(long, value_name = "NAME", default_value = DEV_DB)]
    pub(super) db_name: String,

    /// database user for the postgresql backend
    #[arg(long, value_name = "USER", default_value = DEV_DB)]
    pub(super) db_user: String,

    /// database password for the postgresql backend
    #[arg(long, value_name = "PASSWORD", default_value = DEV_DB)]
    pub(super) db_password: String,
}

/// Resolve the `(--backend, --nodes)` pair to the node count: the
/// backend default (stub 1, every other backend 3) unless `--nodes`
/// says otherwise; the stub supports exactly one node.
pub(super) fn plan(opts: &ClusterOpts) -> Result<usize, String> {
    let want = opts
        .nodes
        .unwrap_or(if opts.backend == Backend::Stub { 1 } else { 3 });
    if want == 0 {
        return Err("need at least one node".into());
    }
    if opts.backend == Backend::Stub && want != 1 {
        return Err(
            "the stub backend supports exactly one node; pick memory, postgresql, cassandra \
             or redis to run a multi-node cluster"
                .into(),
        );
    }
    Ok(want)
}

/// A started cluster: nodes in start order plus the store teardown to
/// run after shutdown.
pub(super) struct Cluster {
    pub(super) nodes: Vec<Arc<ClusterNode>>,
    teardown: Teardown,
}

/// The per-run schema/keyspace/db cleanup (the stores own their pools or
/// connections and expose no DDL surface, so teardown uses raw driver
/// connections like `tests/common`).
enum Teardown {
    None,
    Postgres {
        dsn: String,
        schema: String,
    },
    Cassandra {
        contact_point: String,
        keyspace: String,
    },
    Redis {
        url: String,
    },
}

impl Teardown {
    /// Best effort: a failed drop warns, it never changes the run's
    /// exit code.
    async fn run(self) {
        match self {
            Teardown::None => {}
            Teardown::Postgres { dsn, schema } => {
                match tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await {
                    Ok((client, connection)) => {
                        tokio::spawn(async move {
                            let _ = connection.await;
                        });
                        if let Err(err) = client
                            .execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"), &[])
                            .await
                        {
                            tracing::warn!(%err, schema, "failed to drop the run's schema");
                        }
                    }
                    Err(err) => {
                        tracing::warn!(%err, schema, "failed to connect for schema teardown")
                    }
                }
            }
            Teardown::Cassandra {
                contact_point,
                keyspace,
            } => {
                match scylla::client::session_builder::SessionBuilder::new()
                    .known_node(&contact_point)
                    .build()
                    .await
                {
                    Ok(session) => {
                        if let Err(err) = session
                            .query_unpaged(format!("DROP KEYSPACE IF EXISTS {keyspace}"), ())
                            .await
                        {
                            tracing::warn!(%err, keyspace, "failed to drop the run's keyspace");
                        }
                    }
                    Err(err) => tracing::warn!(
                        %err, keyspace, "failed to connect for keyspace teardown"
                    ),
                }
            }
            Teardown::Redis { url } => {
                if let Err(err) = flush_redis_db(&url).await {
                    tracing::warn!(%err, %url, "failed to flush the run's db");
                }
            }
        }
    }
}

/// FLUSHDB on the db the url selects (start-of-run clean keyspace and
/// teardown alike); a raw driver connection, the store exposes no
/// keyspace-management surface.
async fn flush_redis_db(url: &str) -> Result<(), redis::RedisError> {
    let client = redis::Client::open(url)?;
    let mut con = client.get_connection_manager().await?;
    let _: () = redis::cmd("FLUSHDB").query_async(&mut con).await?;
    Ok(())
}

impl Cluster {
    /// Start nodes named `{name_base}-1` … `{name_base}-{N}` on the
    /// selected backend and wait for the cluster to form. `factories`
    /// holds one factory per node in node order (the ring keeps the
    /// concrete handles to attach per-node clients). Any failure shuts
    /// down what came up and drops the per-run schema/keyspace first.
    pub(super) async fn start(
        name_base: &str,
        opts: &ClusterOpts,
        factories: Vec<Arc<dyn Factory>>,
        config: Config,
    ) -> Result<Self, String> {
        let count = plan(opts)?;
        assert_eq!(factories.len(), count, "one factory per node");
        let mut nodes: Vec<Arc<ClusterNode>> = Vec::with_capacity(count);
        let mut teardown = Teardown::None;
        let built = async {
            match opts.backend {
                Backend::Stub => {
                    let store = Arc::new(StubStore::new(LOOPBACK_ADDR));
                    nodes.push(
                        start_node(
                            &node_name(name_base, 1),
                            store,
                            None,
                            Arc::clone(&factories[0]),
                            config,
                        )
                        .await?,
                    );
                }
                Backend::Memory => {
                    let base = MemoryStore::new();
                    for (index, factory) in factories.into_iter().enumerate() {
                        let addr = reserve_addr().await;
                        let store = Arc::new(base.with_address(&addr));
                        nodes.push(
                            start_node(
                                &node_name(name_base, index + 1),
                                store,
                                Some(addr),
                                factory,
                                config,
                            )
                            .await?,
                        );
                    }
                }
                Backend::Postgresql => {
                    let dsn = format!(
                        "host={} port={} dbname={} user={} password={}",
                        opts.db_host,
                        opts.db_port.unwrap_or(DEFAULT_POSTGRES_PORT),
                        opts.db_name,
                        opts.db_user,
                        opts.db_password
                    );
                    let schema = fresh_store_name();
                    teardown = Teardown::Postgres {
                        dsn: dsn.clone(),
                        schema: schema.clone(),
                    };
                    for (index, factory) in factories.into_iter().enumerate() {
                        let addr = reserve_addr().await;
                        let store = Arc::new(
                            PostgresStore::connect(
                                &dsn,
                                ClusterSchema {
                                    schema: schema.clone(),
                                    prefix: None,
                                },
                                &addr,
                            )
                            .await
                            .map_err(|err| connect_err(&node_name(name_base, index + 1), err))?,
                        );
                        nodes.push(
                            start_node(
                                &node_name(name_base, index + 1),
                                store,
                                Some(addr),
                                factory,
                                config,
                            )
                            .await?,
                        );
                    }
                }
                Backend::Cassandra => {
                    let contact_point = format!(
                        "{}:{}",
                        opts.db_host,
                        opts.db_port.unwrap_or(DEFAULT_CASSANDRA_PORT)
                    );
                    let keyspace = fresh_store_name();
                    teardown = Teardown::Cassandra {
                        contact_point: contact_point.clone(),
                        keyspace: keyspace.clone(),
                    };
                    for (index, factory) in factories.into_iter().enumerate() {
                        let addr = reserve_addr().await;
                        let store = Arc::new(
                            CassandraStore::connect(
                                CassandraConfig {
                                    contact_points: vec![contact_point.clone()],
                                    keyspace: keyspace.clone(),
                                    prefix: None,
                                    replication_factor: 1,
                                },
                                &addr,
                            )
                            .await
                            .map_err(|err| connect_err(&node_name(name_base, index + 1), err))?,
                        );
                        nodes.push(
                            start_node(
                                &node_name(name_base, index + 1),
                                store,
                                Some(addr),
                                factory,
                                config,
                            )
                            .await?,
                        );
                    }
                }
                Backend::Redis => {
                    let url = format!(
                        "redis://{}:{}/{}",
                        opts.db_host,
                        opts.db_port.unwrap_or(DEFAULT_REDIS_PORT),
                        BENCHMARK_DB
                    );
                    // The run owns the db: clean it up front (the store
                    // itself never flushes), flush again at teardown.
                    flush_redis_db(&url)
                        .await
                        .map_err(|err| format!("redis db flush before start: {err}"))?;
                    teardown = Teardown::Redis { url: url.clone() };
                    for (index, factory) in factories.into_iter().enumerate() {
                        let addr = reserve_addr().await;
                        let store = Arc::new(
                            RedisStore::connect_with(&RedisConfig { url: url.clone() }, &addr)
                                .await
                                .map_err(|err| {
                                    connect_err(&node_name(name_base, index + 1), err)
                                })?,
                        );
                        nodes.push(
                            start_node(
                                &node_name(name_base, index + 1),
                                store,
                                Some(addr),
                                factory,
                                config,
                            )
                            .await?,
                        );
                    }
                }
            }
            Ok(())
        }
        .await;
        if let Err(err) = built {
            shutdown_all(&nodes).await;
            teardown.run().await;
            return Err(err);
        }
        if let Err(err) = wait_for_formation(&nodes, count, config.poll_interval).await {
            shutdown_all(&nodes).await;
            teardown.run().await;
            return Err(err);
        }
        let names: Vec<String> = nodes
            .iter()
            .map(|node| node.identity().to_string())
            .collect();
        println!(
            "backend {}, {} node(s): {}",
            opts.backend,
            count,
            names.join(", ")
        );
        Ok(Self { nodes, teardown })
    }

    /// Graceful shutdown of every node (reverse start order), then the
    /// store teardown.
    pub(super) async fn shutdown(self) {
        shutdown_all(&self.nodes).await;
        self.teardown.run().await;
    }
}

/// The node whose current view hosts `target` — a node may only send as
/// a `from` its view places on it (R-ID-4), so pingers and the ring
/// kick run there. On a formed cluster exactly one node places each
/// target.
pub(super) async fn host_of(
    nodes: &[Arc<ClusterNode>],
    target: &TargetId,
) -> Option<Arc<ClusterNode>> {
    for node in nodes {
        let view = node.view().await;
        if let Some(owner) = view.owner(target)
            && owner.node_id == node.identity().node_id()
        {
            return Some(Arc::clone(node));
        }
    }
    None
}

/// The `name@boot_id` identity of the node the current view of `node`
/// hosts `target` on (`?` if the view places it nowhere). Read the
/// **sending** node's view: it is the routing decision the send follows.
pub(super) async fn owner_id(node: &ClusterNode, target: &TargetId) -> String {
    let view = node.view().await;
    match view.owner(target) {
        Some(member) => format!("{}@{}", member.node_id, member.boot_id),
        None => "?".to_owned(),
    }
}

/// Start one node around an already-built store handle: `addr` is both
/// the store's advertise address and the TCP peer listener the builder
/// binds (`None` = the loopback carrier, stub only).
async fn start_node<S: MembershipStore + LeaseStore + 'static>(
    name: &str,
    store: Arc<S>,
    addr: Option<String>,
    factory: Arc<dyn Factory>,
    config: Config,
) -> Result<Arc<ClusterNode>, String> {
    let membership: Arc<dyn MembershipStore> = store.clone();
    let leases: Arc<dyn LeaseStore> = store;
    let builder = ClusterNode::builder()
        .identity(NodeIdentity::new(name))
        .stores(membership, leases)
        .factory(factory)
        .config(config);
    let builder = match addr {
        Some(addr) => builder.advertise_addr(addr),
        None => builder.loopback_transport(),
    };
    builder
        .start()
        .await
        .map_err(|err| format!("{name}: node start failed: {err}"))
}

/// Wait until every node's view holds all `want` members (the cluster
/// formed). The budget scales with `poll_interval`: a new member shows
/// up in every peer's view within one poll tick after its heartbeat.
async fn wait_for_formation(
    nodes: &[Arc<ClusterNode>],
    want: usize,
    poll_interval: Duration,
) -> Result<(), String> {
    let budget = poll_interval * (want as u32 + 1) + Duration::from_secs(5);
    let started = Instant::now();
    loop {
        let mut sizes = Vec::with_capacity(nodes.len());
        for node in nodes {
            sizes.push(node.view().await.len());
        }
        if sizes.iter().all(|size| *size == want) {
            return Ok(());
        }
        if started.elapsed() >= budget {
            return Err(format!(
                "cluster of {want} did not form within {budget:?} (view sizes {sizes:?})"
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Graceful shutdown of every node in `nodes`, reverse start order.
async fn shutdown_all(nodes: &[Arc<ClusterNode>]) {
    for node in nodes.iter().rev() {
        node.shutdown().await;
    }
}

/// Reserve an ephemeral loopback TCP address (bind `:0`, read the port,
/// release): the node binds it right after, and the membership row must
/// carry the *real* port — `:0` would never be dialable by peers (same
/// trick as `tests/common::reserve_port`).
async fn reserve_addr() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve a loopback port");
    listener.local_addr().expect("local addr").to_string()
}

/// A schema/keyspace name unique to this run (`clustard_bench_<pid>_<
/// nanos>`, valid per the stores' `[a-z][a-z0-9_]{0,47}` identifier
/// rule; the stores auto-create it and the teardown drops it).
fn fresh_store_name() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock before the epoch")
        .as_nanos();
    format!("clustard_bench_{}_{nanos}", std::process::id())
}

/// The node-name-prefixed connect failure message shared by the live
/// backend branches.
fn connect_err(node: &str, err: impl std::fmt::Display) -> String {
    format!("{node}: connect: {err}")
}

/// Node name `{base}-{index}` (1-based).
fn node_name(base: &str, index: usize) -> String {
    format!("{base}-{index}")
}
