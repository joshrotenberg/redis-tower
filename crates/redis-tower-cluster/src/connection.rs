//! Cluster-aware Redis connection that routes commands by slot.

use std::borrow::Cow;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use redis_tower::credentials::{
    CredentialProvider, Credentials, StaticCredentials, authenticate_with_refresh,
};
use redis_tower_core::{
    Command, ConnectionConfig, Frame, ProtocolVersion, RedisConnection, RedisError, RespLimits,
    parse_redis_url,
};
use redis_tower_protocol::helpers::{array, bulk};

use crate::key_extractor;
use crate::node_scope::{self, FanOut, NodeTargets};
use crate::slot::slot_for_key;
use crate::topology::{ClusterTopology, NodeAddr, discover_topology_at, host_of};

/// Strategy for selecting which replica to read from.
///
/// Implement this trait to provide custom replica selection logic.
/// Built-in implementations include [`RoundRobinRouting`], [`RandomRouting`],
/// [`FirstReplicaRouting`], and [`AdaptiveReplicaRouting`].
///
/// Defined in `redis-tower` (shared with `redis-tower-sentinel`'s replica
/// routing) and re-exported here under its original path.
pub use redis_tower::{
    AdaptiveReplicaRouting, AdaptiveReplicaRoutingBuilder, AdaptiveReplicaRoutingConfigError,
    ReadRoutingStrategy, ReplicaRoutingOutcome,
};

/// Round-robin across replicas (default).
///
/// Distributes reads evenly across all available replicas for a slot
/// by cycling through them in order.
pub use redis_tower::RoundRobinRouting;

/// Pseudo-random replica selection.
///
/// Uses an atomic counter with a time-based seed to approximate random
/// distribution without requiring an external RNG dependency.
pub use redis_tower::RandomRouting;

/// Always pick the first replica.
///
/// Useful for testing or when replicas are ordered by preference
/// (e.g., closest datacenter first).
pub use redis_tower::FirstReplicaRouting;

/// One in-flight attempt against a replica selected by a routing strategy.
///
/// Dropping an unfinished attempt means its future was cancelled (most often
/// by a command deadline), so cancellation is reported as a health failure.
pub(crate) struct ReplicaRoutingAttempt {
    routing: Arc<dyn ReadRoutingStrategy>,
    replica: Option<NodeAddr>,
    started: Instant,
}

impl ReplicaRoutingAttempt {
    pub(crate) fn new(routing: Arc<dyn ReadRoutingStrategy>, replica: Option<NodeAddr>) -> Self {
        Self {
            routing,
            replica,
            started: Instant::now(),
        }
    }

    pub(crate) fn finish(mut self, outcome: ReplicaRoutingOutcome) {
        if let Some(replica) = self.replica.take() {
            self.routing
                .record_outcome(&replica, self.started.elapsed(), outcome);
        }
    }

    pub(crate) fn discard(mut self) {
        self.replica = None;
    }
}

impl Drop for ReplicaRoutingAttempt {
    fn drop(&mut self) {
        if let Some(replica) = self.replica.take() {
            self.routing.record_outcome(
                &replica,
                self.started.elapsed(),
                ReplicaRoutingOutcome::Failure,
            );
        }
    }
}

pub(crate) fn replica_outcome_for_result<T>(
    result: &Result<T, RedisError>,
) -> Option<ReplicaRoutingOutcome> {
    match result {
        Err(error)
            if error.is_retryable()
                || matches!(
                    error,
                    RedisError::ConnectTimeout
                        | RedisError::CommandTimeout
                        | RedisError::ReconnectFailed { .. }
                ) =>
        {
            Some(ReplicaRoutingOutcome::Failure)
        }
        Ok(_) | Err(RedisError::Redis(_) | RedisError::UnexpectedResponse { .. }) => {
            Some(ReplicaRoutingOutcome::Success)
        }
        Err(_) => None,
    }
}

struct ReplicaRefresh {
    /// Protect the just-observed MOVED against one stale discovery reply.
    moved_slot: Option<u16>,
    retry_at: Instant,
}

#[derive(Clone, Copy)]
enum RoutingSockets<'a> {
    /// Tower's Service::call cannot open a replacement socket.
    Connected,
    /// Async execute can reconnect a node unless this command already tried it.
    ReconnectExcept(&'a [String]),
}

struct RoutedNode {
    addr: String,
    replica: Option<NodeAddr>,
}

/// One direct node connection and the role it was opened for.
///
/// A socket opened for master traffic has no `READONLY` state, so a demoted
/// master's old socket answers replica reads with MOVED; a replica socket
/// keeps serving local reads after its node is promoted and later demoted
/// again. Routing therefore reuses a socket only for the role it was opened
/// for and replaces it when a failover changes the node's role.
struct NodeSocket {
    conn: RedisConnection,
    readonly: bool,
}

impl NodeSocket {
    fn master(conn: RedisConnection) -> Self {
        Self {
            conn,
            readonly: false,
        }
    }

    #[cfg(test)]
    fn replica(conn: RedisConnection) -> Self {
        Self {
            conn,
            readonly: true,
        }
    }
}

/// First wait before routing to a replica again after reconnecting to it
/// failed; doubles per consecutive failure up to
/// [`REPLICA_RECONNECT_MAX_BACKOFF`].
const REPLICA_RECONNECT_BACKOFF: std::time::Duration = std::time::Duration::from_millis(250);

/// Upper bound for [`REPLICA_RECONNECT_BACKOFF`] growth.
const REPLICA_RECONNECT_MAX_BACKOFF: std::time::Duration = std::time::Duration::from_secs(5);

/// A replica whose last reconnect attempt failed: routing skips it until
/// `retry_at`.
pub(crate) struct ReplicaBackoff {
    pub(crate) retry_at: Instant,
    failures: u32,
}

impl ReplicaBackoff {
    pub(crate) fn failed(previous: Option<&Self>) -> Self {
        let failures = previous.map_or(1, |backoff| backoff.failures.saturating_add(1));
        let delay = REPLICA_RECONNECT_BACKOFF
            .saturating_mul(1u32 << failures.saturating_sub(1).min(16))
            .min(REPLICA_RECONNECT_MAX_BACKOFF);
        Self {
            retry_at: Instant::now() + delay,
            failures,
        }
    }
}

/// Maximum number of redirects to follow before giving up.
pub(crate) const MAX_REDIRECTS: usize = 5;

/// Backoff applied before retrying a transient cluster error (TRYAGAIN,
/// CLUSTERDOWN, LOADING). Retries share the redirect budget, so the total
/// transient wait is bounded by `max_redirects * TRANSIENT_RETRY_BACKOFF`.
pub(crate) const TRANSIENT_RETRY_BACKOFF: std::time::Duration =
    std::time::Duration::from_millis(50);

/// Read routing preference for cluster commands.
///
/// Defined in `redis-tower` (shared with `redis-tower-sentinel`'s replica
/// routing) and re-exported here under its original path.
pub use redis_tower::ReadPreference;

/// A Redis Cluster connection that routes commands to the correct node.
///
/// Discovers the cluster topology via CLUSTER SLOTS on the seed node,
/// then maintains connections to masters (and optionally replicas).
///
/// Handles MOVED and ASK redirects automatically. Supports read
/// preference for routing read-only commands to replicas. Node-scoped
/// keyless commands (`DBSIZE`, `FLUSHALL`, `SCRIPT LOAD`, `CONFIG SET`, ...)
/// run on every master, and where accepted on the connected replicas, with
/// combined replies, exactly as described for
/// [`MultiplexedClusterClient`](crate::MultiplexedClusterClient).
///
/// Use [`Self::execute`] for redirects and node-scoped commands. The
/// [`tower_service::Service`] implementation routes to one connected socket
/// and rejects commands that require fan-out before sending anything.
///
/// # Concurrency
///
/// `ClusterConnection` requires exclusive (`&mut self`) access for all
/// operations. It is NOT `Clone`. Share it via
/// [`ClusterClient`](crate::client::ClusterClient)
/// (`Arc<Mutex<ClusterConnection>>`) or use it directly in a single task.
/// For high-concurrency sharing, use
/// [`MultiplexedClusterClient`](crate::multiplexed::MultiplexedClusterClient).
///
/// # Example
///
/// ```no_run
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// use redis_tower_cluster::{ClusterConnection, ReadPreference};
/// use redis_tower_commands::{Get, Set};
///
/// let mut cluster = ClusterConnection::builder("127.0.0.1:7000")
///     .read_preference(ReadPreference::PreferReplica)
///     .connect()
///     .await?;
///
/// cluster.execute(Set::new("key", "value")).await?;
/// // Uses a replica when one is connected, otherwise falls back to the master.
/// let val = cluster.execute(Get::new("key")).await?;
/// # let _ = val;
/// # Ok(())
/// # }
/// ```
pub struct ClusterConnection {
    /// Connections to nodes, keyed by "host:port", with the role each was
    /// opened for.
    nodes: HashMap<String, NodeSocket>,
    /// Current cluster topology.
    topology: ClusterTopology,
    /// Address of a node to use for keyless commands. Re-pointed to a current
    /// master by [`refresh_topology`](Self::refresh_topology).
    default_node: String,
    /// Caller-supplied seed, kept as a last-resort discovery source.
    seed_addr: String,
    /// Replicas whose socket is gone and whose last reconnect failed. A
    /// replica without a socket is otherwise reconnected lazily the next time
    /// routing picks it, so one dropped reply does not disable replica reads
    /// for its slots.
    replica_backoff: HashMap<String, ReplicaBackoff>,
    /// Bound discovery traffic while a failed master remains in CLUSTER SLOTS.
    last_master_repair: Option<Instant>,
    /// A MOVED promoted a known replica. Recheck its slot before the next
    /// replica read, with a separate retry deadline if discovery fails.
    replica_refresh: Option<ReplicaRefresh>,
    /// Host override for Docker/proxy environments.
    host_override: Option<String>,
    /// Per-address mapping for NAT/Kubernetes environments.
    /// Keys are "internal_host:port", values are "external_host:port".
    address_map: Option<HashMap<String, String>>,
    /// Read routing preference.
    read_preference: ReadPreference,
    /// Strategy for selecting which replica to read from.
    read_routing: Arc<dyn ReadRoutingStrategy>,
    /// Maximum MOVED/ASK redirects to follow for a single command.
    max_redirects: usize,
    /// Credential provider for authenticating each node connection.
    credentials: Option<Arc<dyn CredentialProvider>>,
    /// Transport, protocol, and decode settings for every node connection.
    connection_config: ConnectionConfig,
    /// TLS configuration for node connections.
    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    tls: Option<Arc<redis_tower_core::tls::TlsConfig>>,
}

/// Builder for configuring a `ClusterConnection`.
pub struct ClusterConnectionBuilder {
    seed_addr: String,
    host_override: Option<String>,
    address_map: Option<HashMap<String, String>>,
    read_preference: ReadPreference,
    read_routing: Option<Arc<dyn ReadRoutingStrategy>>,
    max_redirects: usize,
    credentials: Option<Arc<dyn CredentialProvider>>,
    connection_config: ConnectionConfig,
    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    tls: Option<Arc<redis_tower_core::tls::TlsConfig>>,
}

impl ClusterConnectionBuilder {
    /// Replay safe settings on seeds, masters, replicas, and replacement sockets.
    ///
    /// See [`redis_tower_core::ConnectionSetup`] for the lifecycle contract.
    pub fn connection_setup(mut self, setup: redis_tower_core::ConnectionSetup) -> Self {
        self.connection_config = self.connection_config.with_setup(setup);
        self
    }

    /// Name every physical connection, including redirect and replacement nodes.
    pub fn client_name(mut self, name: impl AsRef<[u8]>) -> Self {
        self.connection_config = self.connection_config.with_client_name(name);
        self
    }

    /// Set the host override for Docker/proxy environments.
    pub fn host_override(mut self, host: impl Into<String>) -> Self {
        self.host_override = Some(host.into());
        self
    }

    /// Map internal cluster addresses to external addresses.
    ///
    /// In NAT/Kubernetes environments, cluster nodes report internal IPs
    /// that aren't reachable from the client. This mapping translates
    /// internal addresses to external ones.
    ///
    /// Keys are `"internal_host:port"` and values are `"external_host:port"`.
    /// The address map is checked before `host_override`, so explicit
    /// per-address mappings take priority.
    pub fn address_map(mut self, map: HashMap<String, String>) -> Self {
        self.address_map = Some(map);
        self
    }

    /// Set the read preference for keyed, read-only commands.
    ///
    /// [`ReadPreference::Replica`] is strict: when no usable replica connection
    /// is available for the command's slot, the command returns an error
    /// instead of being sent to the master. [`ReadPreference::PreferReplica`]
    /// falls back to the master in that case. Writes always use the master.
    pub fn read_preference(mut self, pref: ReadPreference) -> Self {
        self.read_preference = pref;
        self
    }

    /// Set a custom read routing strategy for replica selection.
    ///
    /// When a read-only command is routed to a replica (based on
    /// [`ReadPreference`]), this strategy determines which replica to use.
    /// If not set, defaults to [`RoundRobinRouting`].
    pub fn read_routing(mut self, strategy: impl ReadRoutingStrategy) -> Self {
        self.read_routing = Some(Arc::new(strategy));
        self
    }

    /// Set the maximum number of MOVED/ASK redirects to follow for a single
    /// command before giving up with an error.
    ///
    /// The initial node attempt is always made, including when `max` is zero.
    /// Each followed redirect is another round-trip, so this bounds the worst
    /// case latency of one command during a resharding. Transient cluster
    /// replies (and `READONLY` from a demoted master) share the same
    /// follow-up budget. Once it is spent, the server's last reply -- `MOVED`,
    /// `ASK`, `TRYAGAIN`, `CLUSTERDOWN`, `READONLY` -- is returned as the error.
    /// No extra discovery round trip is made for an exhausted `READONLY`.
    /// With a zero budget, call [`ClusterConnection::refresh_topology`]
    /// before issuing a new command after a demotion.
    /// Defaults to 5.
    pub fn max_redirects(mut self, max: usize) -> Self {
        self.max_redirects = max;
        self
    }

    /// Authenticate every node connection (seed, masters, replicas, and
    /// reconnects) using the given credential provider.
    ///
    /// Required for ACL-protected or password-protected clusters (most Cloud
    /// and Enterprise deployments). The provider is consulted on every
    /// connection, so credential rotation flows through automatically. Use
    /// [`StaticCredentials`](redis_tower::credentials::StaticCredentials) for a
    /// fixed username/password.
    pub fn credentials(mut self, provider: impl CredentialProvider) -> Self {
        self.credentials = Some(Arc::new(provider));
        self
    }

    /// Set the connection settings used for every cluster node.
    ///
    /// The complete configuration is retained for seed discovery, masters,
    /// replicas, redirect-created connections, topology refreshes, and
    /// reconnects. Authentication is completed before the configured protocol
    /// is negotiated, allowing RESP3 to work with protected clusters.
    pub fn connection_config(mut self, config: ConnectionConfig) -> Self {
        self.connection_config = config;
        self
    }

    /// Set the RESP protocol negotiation policy for every cluster node.
    pub fn protocol(mut self, protocol: ProtocolVersion) -> Self {
        self.connection_config = self.connection_config.with_protocol(protocol);
        self
    }

    /// Set RESP decode limits for every cluster connection.
    ///
    /// The limits apply before any handshake or authentication frames are
    /// decoded and are retained for seed discovery, masters, replicas,
    /// redirect-created connections, and topology refreshes.
    pub fn resp_limits(mut self, limits: RespLimits) -> Self {
        self.connection_config = self.connection_config.with_resp_limits(limits);
        self
    }

    /// Set the TLS configuration for cluster connections.
    ///
    /// When set, all connections to cluster nodes (seed, masters, and
    /// replicas) will use TLS. The hostname for SNI verification is
    /// derived from each node's address.
    ///
    /// Requires the `tls-rustls` or `tls-native-tls` feature.
    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    pub fn tls(mut self, tls: redis_tower_core::tls::TlsConfig) -> Self {
        self.tls = Some(Arc::new(tls));
        self
    }

    /// Connect to the cluster.
    pub async fn connect(self) -> Result<ClusterConnection, RedisError> {
        ClusterConnection::connect_inner(
            &self.seed_addr,
            self.host_override,
            self.address_map,
            self.read_preference,
            self.read_routing,
            self.max_redirects,
            self.credentials,
            self.connection_config,
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            self.tls,
        )
        .await
    }
}

/// Parsed redirect from a MOVED or ASK error.
#[derive(Debug)]
pub(crate) enum Redirect {
    Moved { slot: u16, addr: String },
    Ask { slot: u16, addr: String },
}

impl Redirect {
    /// Resolve the target against `from`, the node that sent the redirect:
    /// see [`resolve_redirect_addr`].
    pub(crate) fn resolved_against(self, from: &str) -> Self {
        match self {
            Self::Moved { slot, addr } => Self::Moved {
                slot,
                addr: resolve_redirect_addr(&addr, from),
            },
            Self::Ask { slot, addr } => Self::Ask {
                slot,
                addr: resolve_redirect_addr(&addr, from),
            },
        }
    }
}

/// A redirect target with an empty host (`MOVED 3999 :6381`) names a node on
/// the host that sent the redirect. Redis sends that form when the node does
/// not know its own endpoint: a single-node cluster, or
/// `cluster-preferred-endpoint-type unknown-endpoint`.
pub(crate) fn resolve_redirect_addr(addr: &str, from: &str) -> String {
    match addr.rsplit_once(':') {
        Some(("", port)) if port.parse::<u16>().is_ok() => format!("{}:{port}", host_of(from)),
        _ => addr.to_string(),
    }
}

impl ClusterConnection {
    #[cfg(test)]
    pub(crate) fn empty_for_test() -> Self {
        Self {
            nodes: HashMap::new(),
            topology: ClusterTopology::new(Vec::new()),
            default_node: String::new(),
            seed_addr: String::new(),
            replica_backoff: HashMap::new(),
            last_master_repair: None,
            replica_refresh: None,
            host_override: None,
            address_map: None,
            read_preference: ReadPreference::Master,
            read_routing: Arc::new(RoundRobinRouting::new()),
            max_redirects: MAX_REDIRECTS,
            credentials: None,
            connection_config: ConnectionConfig::default(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            tls: None,
        }
    }

    /// Connect to a cluster using a seed node address.
    pub async fn connect(seed_addr: &str) -> Result<Self, RedisError> {
        Self::connect_inner(
            seed_addr,
            None,
            None,
            ReadPreference::Master,
            None,
            MAX_REDIRECTS,
            None,
            ConnectionConfig::default(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            None,
        )
        .await
    }

    /// Connect to a cluster, remapping all node hosts to `host_override`.
    pub async fn connect_with_host(
        seed_addr: &str,
        host_override: &str,
    ) -> Result<Self, RedisError> {
        Self::connect_inner(
            seed_addr,
            Some(host_override.to_string()),
            None,
            ReadPreference::Master,
            None,
            MAX_REDIRECTS,
            None,
            ConnectionConfig::default(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            None,
        )
        .await
    }

    /// Connect to a cluster from a Redis URL.
    ///
    /// `redis://[user:pass@]host:port` connects in the clear; `rediss://...`
    /// enables TLS (rustls -- system roots with a webpki-roots fallback, so it
    /// validates against managed Redis out of the box). A username/password in
    /// the URL authenticates every node connection (ACL user, or legacy
    /// password-only for `redis://:pass@`). For a custom TLS config or host
    /// override, use [`builder`](Self::builder).
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// use redis_tower_cluster::ClusterConnection;
    ///
    /// let cluster =
    ///     ClusterConnection::connect_url("rediss://default:secret@cluster.example.com:6379")
    ///         .await?;
    /// # let _ = cluster;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connect_url(url: &str) -> Result<Self, RedisError> {
        let (seed, credentials, tls) = parse_cluster_url(url)?;
        let mut builder = Self::builder(seed);
        if let Some(creds) = credentials {
            builder = builder.credentials(creds);
        }
        if tls {
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            {
                builder = builder.tls(default_url_tls());
            }
            #[cfg(not(any(feature = "tls-rustls", feature = "tls-native-tls")))]
            {
                return Err(tls_feature_required());
            }
        }
        builder.connect().await
    }

    /// Create a builder for configuring the connection.
    pub fn builder(seed_addr: impl Into<String>) -> ClusterConnectionBuilder {
        ClusterConnectionBuilder {
            seed_addr: seed_addr.into(),
            host_override: None,
            address_map: None,
            read_preference: ReadPreference::Master,
            read_routing: None,
            max_redirects: MAX_REDIRECTS,
            credentials: None,
            connection_config: ConnectionConfig::default(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            tls: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn connect_inner(
        seed_addr: &str,
        host_override: Option<String>,
        address_map: Option<HashMap<String, String>>,
        read_preference: ReadPreference,
        read_routing: Option<Arc<dyn ReadRoutingStrategy>>,
        max_redirects: usize,
        credentials: Option<Arc<dyn CredentialProvider>>,
        connection_config: ConnectionConfig,
        #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))] tls: Option<
            Arc<redis_tower_core::tls::TlsConfig>,
        >,
    ) -> Result<Self, RedisError> {
        let connector = ClusterNodeConnector::new(
            connection_config.clone(),
            credentials.clone(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            tls.clone(),
        );
        let mut seed_conn = connector.connect(seed_addr, false).await?;
        let mut topology = discover_topology_at(&mut seed_conn, seed_addr).await?;

        if let Some(ref map) = address_map {
            remap_topology_with_map(&mut topology, map);
        }
        if let Some(ref host) = host_override {
            remap_topology(&mut topology, host);
        }

        let mut nodes = HashMap::new();
        let mut default_node = String::new();

        // Connect to all masters, best-effort: one that cannot be reached
        // now (listed mid-failover, restarting) is connected lazily when a
        // command routes to it, so its outage does not stop the connection
        // from serving every other slot. Only a cluster with no reachable
        // master fails to connect.
        let masters = dedup_node_addrs(topology.master_addrs());
        let mut first_error = None;
        for addr in &masters {
            match connector.connect(addr, false).await {
                Ok(conn) => {
                    if default_node.is_empty() {
                        default_node.clone_from(addr);
                    }
                    nodes.insert(addr.clone(), NodeSocket::master(conn));
                }
                Err(error) => {
                    tracing::warn!(
                        addr,
                        %error,
                        "cluster: master unreachable at connect; connecting lazily"
                    );
                    first_error.get_or_insert(error);
                }
            }
        }
        if nodes.is_empty()
            && let Some(error) = first_error
        {
            return Err(error);
        }

        // Connect to replicas if read preference uses them, best-effort: an
        // unconnected replica is reconnected when routing picks it.
        if read_preference != ReadPreference::Master {
            for addr in dedup_node_addrs(topology.replica_addrs()) {
                if nodes.contains_key(&addr) {
                    continue;
                }
                match connector.connect(&addr, true).await {
                    Ok(conn) => {
                        nodes.insert(
                            addr,
                            NodeSocket {
                                conn,
                                readonly: true,
                            },
                        );
                    }
                    Err(error) => {
                        tracing::debug!(addr, %error, "cluster: replica unreachable at connect");
                    }
                }
            }
        }

        if default_node.is_empty() {
            nodes.insert(seed_addr.to_string(), NodeSocket::master(seed_conn));
            default_node = seed_addr.to_string();
        }

        let read_routing = read_routing.unwrap_or_else(|| Arc::new(RoundRobinRouting::new()));

        Ok(Self {
            nodes,
            topology,
            default_node,
            seed_addr: seed_addr.to_string(),
            replica_backoff: HashMap::new(),
            last_master_repair: None,
            replica_refresh: None,
            host_override,
            address_map,
            read_preference,
            read_routing,
            max_redirects,
            credentials,
            connection_config,
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            tls,
        })
    }

    /// Re-authenticate every established master and replica connection.
    ///
    /// A socket whose `AUTH` fails is discarded so the next command rebuilds
    /// it through the configured credential provider. All current nodes are
    /// attempted before the first error is returned.
    pub async fn reauthenticate_all(
        &mut self,
        credentials: &Credentials,
    ) -> Result<(), RedisError> {
        let addresses: Vec<String> = self.nodes.keys().cloned().collect();
        let mut first_error = None;
        for address in addresses {
            let Some(mut socket) = self.nodes.remove(&address) else {
                continue;
            };
            match socket.conn.execute(credentials.auth_command()).await {
                Ok(()) => {
                    self.nodes.insert(address, socket);
                }
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Execute a command, routing it to the correct cluster node.
    ///
    /// Handles MOVED and ASK redirects transparently. A deadline carried by
    /// [`redis_tower_core::WithDeadline`] bounds the complete routing,
    /// redirect, reconnect, and retry operation.
    pub async fn execute<Cmd: Command>(&mut self, cmd: Cmd) -> Result<Cmd::Response, RedisError> {
        let deadline = cmd.deadline();
        if deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
            return Err(RedisError::CommandTimeout);
        }
        let operation = self.execute_routed(cmd);

        match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, operation)
                .await
                .map_err(|_elapsed| RedisError::CommandTimeout)?,
            None => operation.await,
        }
    }

    /// Execute after the caller has captured and arranged enforcement of the
    /// command deadline. Keeping this separate lets [`crate::ClusterClient`]
    /// include acquisition of its cluster-wide mutex in the same timeout.
    pub(crate) async fn execute_routed<Cmd: Command>(
        &mut self,
        cmd: Cmd,
    ) -> Result<Cmd::Response, RedisError> {
        let cmd_frame = cmd.to_frame();
        reject_nonzero_select(&cmd_frame)?;
        if let Some(fan_out) = node_scope::fan_out(&cmd_frame) {
            let reply = self.execute_fan_out(&cmd_frame, fan_out).await?;
            return cmd.parse_response(reply);
        }
        if let Some(pending) = &mut self.replica_refresh
            && Instant::now() >= pending.retry_at
            && key_extractor::is_readonly_command(&cmd_frame)
        {
            // Retry even after cancellation. Only the first verification
            // favors MOVED over discovery. A second failover can make the
            // local patch stale without another write to trigger MOVED.
            pending.retry_at = Instant::now() + std::time::Duration::from_secs(1);
            let moved_slot = pending.moved_slot.take();
            let _ = self.refresh_nodes(None, moved_slot).await;
        }
        let strict_replica_slot = strict_replica_read_slot(self.read_preference, &cmd_frame);
        let initial_route = self.route_command(&cmd_frame, RoutingSockets::ReconnectExcept(&[]))?;

        let mut target_node = initial_route.addr;
        let mut target_replica = initial_route.replica;
        let mut send_asking = false;
        let mut followups_used = 0usize;
        // Replicas this command failed to connect to. Their routing backoff
        // can expire while another replica is being tried (a connect can take
        // longer than the backoff), so it alone does not end re-routing.
        let mut failed_replicas: Vec<String> = Vec::new();

        let exhausted = loop {
            let attempt = target_replica.clone().map(|replica| {
                ReplicaRoutingAttempt::new(Arc::clone(&self.read_routing), Some(replica))
            });
            // A previous command deadline or I/O error may have quarantined
            // this node's socket, or a failover may have changed the role its
            // socket was opened for. Reconnect lazily before routing the next
            // command to it.
            if let Err(error) = self
                .ensure_connection(&target_node, target_replica.is_some())
                .await
            {
                if target_replica.is_none() {
                    // No bytes have been sent. Never redirect an ASK target.
                    if followups_used == 0
                        && self.max_redirects > 0
                        && is_node_connection_error(&error)
                    {
                        let slot = key_extractor::extract_key(&cmd_frame).map(slot_for_key);
                        if let Some(owner) = self.repair_master(slot, &target_node).await {
                            target_node = owner;
                            followups_used += 1;
                            continue;
                        }
                    }
                    return Err(error);
                }
                // Back this replica off and route again: another replica,
                // the master (PreferReplica), or replica_unavailable. Each
                // failure removes one candidate for the rest of this command,
                // so this terminates.
                tracing::debug!(
                    replica = %target_node,
                    %error,
                    "cluster: replica reconnect failed; routing around it"
                );
                self.note_replica_reconnect_failure(&target_node);
                failed_replicas.push(target_node.clone());
                drop(attempt);
                let route = self.route_command(
                    &cmd_frame,
                    RoutingSockets::ReconnectExcept(&failed_replicas),
                )?;
                target_node = route.addr;
                target_replica = route.replica;
                continue;
            }
            let response = if send_asking {
                // ASKING is connection-local and one-shot, so keep it in the
                // same checked-out exchange as the migrated command.
                let mut replies = self
                    .execute_pipeline_on_node(
                        &target_node,
                        vec![array(vec![bulk("ASKING")]), cmd_frame.clone()],
                    )
                    .await?
                    .into_iter();
                // A rejected ASKING leaves the command to run without the
                // migration flag; its reply is not the answer to trust.
                parse_setup_ok(
                    replies.next().ok_or(RedisError::ConnectionClosed)?,
                    "ASKING OK response",
                )?;
                replies.next().ok_or(RedisError::ConnectionClosed)?
            } else {
                self.execute_pipeline_on_node(&target_node, vec![cmd_frame.clone()])
                    .await?
                    .into_iter()
                    .next()
                    .ok_or(RedisError::ConnectionClosed)?
            };
            if let Some(attempt) = attempt {
                attempt.finish(ReplicaRoutingOutcome::Success);
            }

            match parse_redirect(&response).map(|redirect| redirect.resolved_against(&target_node))
            {
                Some(Redirect::Moved { slot, addr }) => {
                    tracing::debug!(slot, from_addr = %target_node, to_addr = %addr, kind = "MOVED", "cluster redirect");
                    if let Some(request_slot) = strict_replica_slot {
                        // MOVED identifies a master. Retain its authoritative
                        // ownership update, but never replay a strict replica
                        // read against that master.
                        let addr = self.remap_addr(&addr);
                        self.update_slot_owner(slot, &addr);
                        return Err(replica_unavailable(request_slot));
                    }
                    if followups_used >= self.max_redirects {
                        break response;
                    }
                    followups_used += 1;
                    let addr = self.remap_addr(&addr);
                    // Patch synchronously. The next iteration opens the
                    // master socket, which can fail or be cancelled.
                    self.update_slot_owner(slot, &addr);
                    target_node = addr;
                    target_replica = None;
                    send_asking = false;
                    continue;
                }
                Some(Redirect::Ask { slot, addr }) => {
                    tracing::debug!(slot, to_addr = %addr, kind = "ASK", "cluster redirect");
                    if let Some(request_slot) = strict_replica_slot {
                        // ASKING plus the command would run on the migrating
                        // master. Strict replica reads fail instead.
                        return Err(replica_unavailable(request_slot));
                    }
                    if followups_used >= self.max_redirects {
                        break response;
                    }
                    followups_used += 1;
                    let addr = self.remap_addr(&addr);
                    target_node = addr;
                    target_replica = None;
                    send_asking = true;
                    continue;
                }
                None => {
                    // Transient cluster errors: retry within the redirect
                    // budget rather than surfacing on first occurrence.
                    if let Some(transient) = TransientError::from_frame(&response) {
                        if followups_used >= self.max_redirects {
                            break response;
                        }
                        followups_used += 1;
                        if transient == TransientError::ClusterDown {
                            // The cluster view may be stale (election / moved
                            // slots); refresh best-effort and re-route the key.
                            let _ = self.refresh_topology().await;
                            let route = self.route_command(
                                &cmd_frame,
                                RoutingSockets::ReconnectExcept(&failed_replicas),
                            )?;
                            target_node = route.addr;
                            target_replica = route.replica;
                            send_asking = false;
                        }
                        tracing::debug!(?transient, node = %target_node, "transient cluster error; retrying");
                        tokio::time::sleep(TRANSIENT_RETRY_BACKOFF).await;
                        continue;
                    }
                    if target_replica.is_none() && is_readonly_reply(&response) {
                        // A demoted master rejected the command before running
                        // it (see MultiplexedClusterClient), so re-sending is
                        // safe even for a non-idempotent write. Refresh inline:
                        // this connection is exclusively owned.
                        if followups_used >= self.max_redirects {
                            return Err(redis_error_from_reply(&response));
                        }
                        tracing::warn!(
                            node = %target_node,
                            "cluster: master answered READONLY; refreshing topology"
                        );
                        followups_used += 1;
                        if let Err(error) = self.refresh_topology().await {
                            tracing::debug!(%error, "cluster: refresh after READONLY failed");
                        }
                        let route = self.route_command(
                            &cmd_frame,
                            RoutingSockets::ReconnectExcept(&failed_replicas),
                        )?;
                        if route.addr == target_node {
                            // The refresh has not observed the promotion yet.
                            tokio::time::sleep(TRANSIENT_RETRY_BACKOFF).await;
                        }
                        target_node = route.addr;
                        target_replica = route.replica;
                        send_asking = false;
                        continue;
                    }
                    if let Frame::Error(ref e) = response {
                        return Err(RedisError::Redis(String::from_utf8_lossy(e).into_owned()));
                    }
                    return cmd.parse_response(response);
                }
            }
        };

        // Return the server's own reply (MOVED, ASK, TRYAGAIN, CLUSTERDOWN,
        // ...) so callers can classify it; the budget is a client limit.
        tracing::warn!(
            max_redirects = self.max_redirects,
            "cluster: redirect budget exhausted"
        );
        Err(redis_error_from_reply(&exhausted))
    }

    /// Run a node-scoped command on every node of its scope and combine the
    /// replies; see `node_scope`. As in the multiplexed client, a master
    /// answering READONLY triggers a refresh and the command then runs on the
    /// masters that have not answered yet, and a TRYAGAIN, CLUSTERDOWN, or
    /// LOADING node is retried after a backoff (CLUSTERDOWN after a refresh),
    /// within the redirect budget. Replicas are best-effort: one that cannot
    /// be connected is skipped.
    async fn execute_fan_out(
        &mut self,
        frame: &Frame,
        fan_out: FanOut,
    ) -> Result<Frame, RedisError> {
        let mut replies: std::collections::BTreeMap<String, Result<Frame, RedisError>> =
            std::collections::BTreeMap::new();
        let mut rounds = 0usize;
        loop {
            let mut masters = dedup_node_addrs(self.topology.master_addrs());
            // A new cluster can report no slots yet. Keep bootstrap commands
            // on the same seed as other keyless commands.
            if masters.is_empty() {
                masters.push(self.default_node.clone());
            }
            let replicas = if fan_out.targets == NodeTargets::MastersAndReplicas
                && self.read_preference != ReadPreference::Master
            {
                let mut replicas = dedup_node_addrs(self.topology.replica_addrs());
                let now = Instant::now();
                replicas.retain(|addr| {
                    self.replica_eligible(addr, RoutingSockets::ReconnectExcept(&[]), now)
                });
                replicas
            } else {
                Vec::new()
            };
            let targets: Vec<(String, bool)> = masters
                .into_iter()
                .map(|addr| (addr, false))
                .chain(replicas.into_iter().map(|addr| (addr, true)))
                .filter(|(addr, _)| !replies.contains_key(addr))
                .collect();

            let mut retry = Vec::new();
            let mut demoted = false;
            let mut cluster_down = false;
            for (addr, replica) in targets {
                if let Err(error) = self.ensure_connection(&addr, replica).await {
                    if replica {
                        self.note_replica_reconnect_failure(&addr);
                    } else {
                        replies.insert(addr, Err(error));
                    }
                    continue;
                }
                let reply = self
                    .execute_pipeline_on_node(&addr, vec![frame.clone()])
                    .await
                    .and_then(|replies| {
                        replies
                            .into_iter()
                            .next()
                            .ok_or(RedisError::ConnectionClosed)
                    });
                if !replica && matches!(&reply, Ok(frame) if is_readonly_reply(frame)) {
                    demoted = true;
                    retry.push((addr, reply));
                    continue;
                }
                if let Ok(frame) = &reply
                    && let Some(transient) = TransientError::from_frame(frame)
                {
                    cluster_down |= transient == TransientError::ClusterDown;
                    retry.push((addr, reply));
                    continue;
                }
                replies.insert(addr, reply);
            }
            if retry.is_empty() {
                break;
            }
            if rounds >= self.max_redirects {
                replies.extend(retry);
                break;
            }
            rounds += 1;
            tracing::warn!(
                demoted,
                "cluster: node-scoped command rejected by some nodes; retrying them"
            );
            if (demoted || cluster_down)
                && let Err(error) = self.refresh_topology().await
            {
                tracing::debug!(%error, "cluster: refresh during node-scoped retry failed");
            }
            // Avoid spending every retry on the same demoted master
            // before the promotion becomes visible in CLUSTER SLOTS.
            if !demoted
                || self.topology.slot_ranges().is_empty()
                || self.topology.master_addrs().iter().any(|owner| {
                    let addr = owner.addr_string();
                    retry.iter().any(|(node, _)| *node == addr)
                })
            {
                tokio::time::sleep(TRANSIENT_RETRY_BACKOFF).await;
            }
        }
        node_scope::aggregate(fan_out.aggregate, replies)
    }

    /// Run a pipeline on one node while making cancellation quarantine-safe.
    ///
    /// The connection is removed from the reusable node map before the first
    /// wire await and returned only after every response is read successfully.
    /// Dropping this future (for example when a command deadline expires), or
    /// encountering an I/O/protocol error, therefore drops the socket instead
    /// of leaving an unread response for a successor.
    async fn execute_pipeline_on_node(
        &mut self,
        addr: &str,
        frames: Vec<Frame>,
    ) -> Result<Vec<Frame>, RedisError> {
        let mut socket = self
            .nodes
            .remove(addr)
            .ok_or_else(|| RedisError::Redis(format!("no connection for node {addr}")))?;
        match socket.conn.execute_pipeline(frames).await {
            Ok(responses) => {
                self.nodes.insert(addr.to_string(), socket);
                Ok(responses)
            }
            Err(error) => Err(error),
        }
    }

    /// Run a complete WATCH/MULTI/EXEC exchange on one master connection.
    ///
    /// As with [`execute_pipeline_on_node`](Self::execute_pipeline_on_node),
    /// the connection is removed from the reusable map before the first wire
    /// await. Cancellation or an incomplete exchange therefore quarantines
    /// the socket instead of leaving transaction state behind for a successor.
    async fn execute_transaction_on_node(
        &mut self,
        addr: &str,
        watch_frames: Vec<Frame>,
        command_frames: Vec<Frame>,
    ) -> Result<Option<Vec<Frame>>, RedisError> {
        let mut socket = self
            .nodes
            .remove(addr)
            .ok_or_else(|| RedisError::Redis(format!("no connection for node {addr}")))?;
        match socket
            .conn
            .execute_transaction(watch_frames, command_frames)
            .await
        {
            Ok(responses) => {
                self.nodes.insert(addr.to_string(), socket);
                Ok(responses)
            }
            Err(error) => Err(error),
        }
    }

    /// Resolve a hash slot to its master. Only a genuinely keyless transaction
    /// may use the default node; a keyed transaction fails closed when the
    /// current topology cannot prove who owns its slot.
    fn transaction_node(&self, slot: Option<u16>) -> Result<String, RedisError> {
        match slot {
            Some(slot) => self
                .topology
                .master_for_slot(slot)
                .map(NodeAddr::addr_string)
                .ok_or_else(|| {
                    RedisError::Redis(format!(
                        "CLUSTERDOWN no known master owns transaction slot {slot}"
                    ))
                }),
            None => Ok(self.default_node.clone()),
        }
    }

    /// Determine which node should handle a command based on its key
    /// and read preference.
    fn route_command(
        &self,
        frame: &Frame,
        sockets: RoutingSockets<'_>,
    ) -> Result<RoutedNode, RedisError> {
        if let Some(key) = key_extractor::extract_key(frame) {
            let slot = slot_for_key(key);

            // For read-only commands with replica preference, try a replica.
            if self.read_preference != ReadPreference::Master
                && key_extractor::is_readonly_command(frame)
            {
                if let Some(route) = self.pick_replica(slot, sockets) {
                    return Ok(route);
                }
                if self.read_preference == ReadPreference::Replica {
                    return Err(replica_unavailable(slot));
                }
                // PreferReplica falls through to master.
            }

            // Async execute reconnects the owner lazily. Synchronous
            // Service routing retains its connected default-node fallback.
            if let Some(owner) = self.topology.master_for_slot(slot) {
                let addr = owner.addr_string();
                if matches!(sockets, RoutingSockets::ReconnectExcept(_))
                    || self.nodes.get(&addr).is_some_and(|socket| !socket.readonly)
                {
                    return Ok(RoutedNode {
                        addr,
                        replica: None,
                    });
                }
            }
        }
        Ok(RoutedNode {
            addr: self.default_node.clone(),
            replica: None,
        })
    }

    /// A dead master cannot reply MOVED. Discover a replacement before
    /// dispatch, excluding the endpoint whose connection just failed.
    async fn repair_master(&mut self, slot: Option<u16>, failed: &str) -> Option<String> {
        if self
            .last_master_repair
            .is_some_and(|last| last.elapsed() < std::time::Duration::from_secs(1))
        {
            return None;
        }
        self.last_master_repair = Some(Instant::now());
        self.refresh_nodes(Some(failed), None).await.ok()?;
        let owner = self.transaction_node(slot).ok()?;
        (owner != failed
            && self
                .nodes
                .get(&owner)
                .is_some_and(|socket| !socket.readonly))
        .then_some(owner)
    }

    /// Reads and fan-out share the same reconnect backoff. A usable
    /// replica socket needs no reconnect, even during backoff.
    fn replica_eligible(&self, addr: &str, sockets: RoutingSockets<'_>, now: Instant) -> bool {
        let connected = self.nodes.get(addr).is_some_and(|socket| socket.readonly);
        match sockets {
            RoutingSockets::Connected => connected,
            RoutingSockets::ReconnectExcept(excluded) => {
                !excluded.iter().any(|failed| failed == addr)
                    && (connected
                        || self
                            .replica_backoff
                            .get(addr)
                            .is_none_or(|backoff| backoff.retry_at <= now))
            }
        }
    }

    /// Pick a replica for a given slot using the configured read routing
    /// strategy, filtering candidates before invoking the selector.
    fn pick_replica(&self, slot: u16, sockets: RoutingSockets<'_>) -> Option<RoutedNode> {
        let replicas = self.topology.replicas_for_slot(slot).unwrap_or(&[]);
        let now = Instant::now();
        let is_eligible =
            |replica: &NodeAddr| self.replica_eligible(&replica.addr_string(), sockets, now);
        let available = if replicas.iter().all(&is_eligible) {
            Cow::Borrowed(replicas)
        } else {
            // Never expose a replica in reconnect backoff to a
            // caller-provided routing strategy.
            Cow::Owned(
                replicas
                    .iter()
                    .filter(|replica| is_eligible(replica))
                    .cloned()
                    .collect(),
            )
        };
        let selected = self.read_routing.select_replica(slot, &available)?.clone();
        Some(RoutedNode {
            addr: selected.addr_string(),
            replica: Some(selected),
        })
    }

    /// Record a failed replica reconnect, growing its routing backoff.
    fn note_replica_reconnect_failure(&mut self, addr: &str) {
        let backoff = ReplicaBackoff::failed(self.replica_backoff.get(addr));
        self.replica_backoff.insert(addr.to_string(), backoff);
    }

    /// Remap an address using the address map or host override.
    ///
    /// The address map is checked first for an exact match. If no match
    /// is found, the host override is applied (replacing the host but
    /// keeping the port).
    fn remap_addr(&self, addr: &str) -> String {
        if let Some(ref map) = self.address_map
            && let Some(mapped) = map.get(addr)
        {
            return mapped.clone();
        }
        if let Some(ref host) = self.host_override
            && let Some((_old_host, port)) = addr.rsplit_once(':')
        {
            return format!("{host}:{port}");
        }
        addr.to_string()
    }

    /// The connector every node socket is opened through.
    fn connector(&self) -> ClusterNodeConnector {
        ClusterNodeConnector::new(
            self.connection_config.clone(),
            self.credentials.clone(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            self.tls.clone(),
        )
    }

    /// Ensure we have a connection to the given address opened for the given
    /// role (`readonly` for replica reads).
    ///
    /// A socket opened for the other role -- the node changed role in a
    /// failover -- is replaced rather than reused; see [`NodeSocket`].
    async fn ensure_connection(&mut self, addr: &str, readonly: bool) -> Result<(), RedisError> {
        if self
            .nodes
            .get(addr)
            .is_some_and(|socket| socket.readonly == readonly)
        {
            return Ok(());
        }
        let conn = self.connector().connect(addr, readonly).await?;
        self.replica_backoff.remove(addr);
        self.nodes
            .insert(addr.to_string(), NodeSocket { conn, readonly });
        Ok(())
    }

    /// Update the topology to assign a single slot to a new node (after MOVED).
    ///
    /// Patches only the named slot, splitting its containing range if needed,
    /// so a single-slot MOVED during resharding does not steal the whole range.
    /// See [`ClusterTopology::reassign_slot`].
    fn update_slot_owner(&mut self, slot: u16, addr: &str) {
        if let Some((host, port_str)) = addr.rsplit_once(':')
            && let Ok(port) = port_str.parse::<u16>()
        {
            let master = NodeAddr {
                host: host.to_string(),
                port,
            };
            if self.read_preference != ReadPreference::Master
                && self.topology.remove_replica(&master)
            {
                // A promotion affects every range listing the node as a
                // replica, even though MOVED only tells us one new owner.
                self.replica_refresh = Some(ReplicaRefresh {
                    moved_slot: Some(slot),
                    retry_at: Instant::now(),
                });
            }
            self.topology.reassign_slot(slot, master);
        }
    }

    /// Get the current cluster topology.
    pub fn topology(&self) -> &ClusterTopology {
        &self.topology
    }

    /// Get the current read preference.
    pub fn read_preference(&self) -> ReadPreference {
        self.read_preference
    }

    /// Refresh the cluster topology and reconcile node connections.
    ///
    /// `CLUSTER SLOTS` is asked of each connected node in turn, then of the
    /// caller's original seed, until one reports slot owners: a dead node, or
    /// one that lost its cluster state (restarted without `nodes.conf`) and
    /// reports an empty map, is skipped rather than committed. Sockets for
    /// nodes that left the topology are closed, new masters (and replicas,
    /// when the read preference uses them) are connected best-effort -- one
    /// that cannot be reached now is connected lazily when routing needs it --
    /// and the keyless default moves to a current master if its node was
    /// demoted or removed.
    pub async fn refresh_topology(&mut self) -> Result<(), RedisError> {
        self.refresh_nodes(None, None).await
    }

    async fn refresh_nodes(
        &mut self,
        failed: Option<&str>,
        moved_slot: Option<u16>,
    ) -> Result<(), RedisError> {
        let mut topology = self.discover_current_topology(failed).await?;

        if let Some(ref map) = self.address_map {
            remap_topology_with_map(&mut topology, map);
        }
        if let Some(ref host) = self.host_override {
            remap_topology(&mut topology, host);
        }

        if let Some(slot) = moved_slot
            && topology.master_for_slot(slot) != self.topology.master_for_slot(slot)
        {
            return Ok(());
        }
        let masters = dedup_node_addrs(topology.master_addrs());
        let replicas = if self.read_preference == ReadPreference::Master {
            Vec::new()
        } else {
            dedup_node_addrs(topology.replica_addrs())
        };
        // Publish routing before replacing any role-specific sockets.
        // Cancellation during connect then leaves lazy reconnects, never
        // a new socket paired with the previous role map.
        self.topology = topology;
        self.replica_refresh = None;
        if !masters.contains(&self.default_node)
            && let Some(first) = masters.first()
        {
            self.default_node.clone_from(first);
        }
        self.nodes
            .retain(|addr, _| masters.contains(addr) || replicas.contains(addr));
        self.replica_backoff
            .retain(|addr, _| replicas.contains(addr));

        let connector = self.connector();
        for (addrs, readonly) in [(&masters, false), (&replicas, true)] {
            for addr in addrs {
                if Some(addr.as_str()) == failed {
                    continue;
                }
                if self
                    .nodes
                    .get(addr)
                    .is_some_and(|socket| socket.readonly == readonly)
                {
                    continue;
                }
                match connector.connect(addr, readonly).await {
                    Ok(conn) => {
                        self.replica_backoff.remove(addr);
                        self.nodes
                            .insert(addr.clone(), NodeSocket { conn, readonly });
                    }
                    Err(error) => {
                        if readonly {
                            self.note_replica_reconnect_failure(addr);
                        }
                        tracing::debug!(
                            addr,
                            readonly,
                            %error,
                            "cluster: node unreachable during refresh; connecting lazily"
                        );
                    }
                }
            }
        }

        // Keep the default while it is a connected master; otherwise move it
        // to the first connected master (as startup chooses), falling back
        // to the first listed one only when none is connected.
        let connected = |addr: &String| self.nodes.get(addr).is_some_and(|socket| !socket.readonly);
        if !(masters.contains(&self.default_node) && connected(&self.default_node))
            && let Some(next) = masters
                .iter()
                .find(|addr| connected(addr))
                .or(masters.first())
            && *next != self.default_node
        {
            tracing::info!(
                previous = %self.default_node,
                current = %next,
                "cluster: default node for keyless commands moved after topology refresh"
            );
            self.default_node.clone_from(next);
        }
        Ok(())
    }

    /// Run `CLUSTER SLOTS` against the first node that answers with at least
    /// one slot owner.
    async fn discover_current_topology(
        &mut self,
        failed: Option<&str>,
    ) -> Result<ClusterTopology, RedisError> {
        let mut candidates: Vec<String> = self.nodes.keys().cloned().collect();
        // Ask known masters before replicas, in a stable order.
        candidates.sort_by_key(|addr| {
            (
                self.nodes.get(addr).is_some_and(|s| s.readonly),
                addr.clone(),
            )
        });
        // Then listed nodes without a socket (replicas are not connected under
        // `ReadPreference::Master`), then the original seed.
        let listed = self
            .topology
            .master_addrs()
            .into_iter()
            .chain(self.topology.replica_addrs())
            .map(NodeAddr::addr_string);
        for addr in listed.chain(std::iter::once(self.seed_addr.clone())) {
            if !addr.is_empty() && !candidates.contains(&addr) {
                candidates.push(addr);
            }
        }

        let mut last_error = RedisError::ConnectionClosed;
        for addr in candidates {
            if Some(addr.as_str()) == failed {
                continue;
            }
            // Reuse an existing socket, keeping it only if the exchange
            // completed; otherwise open a short-lived one.
            let result = match self.nodes.remove(&addr) {
                Some(mut socket) => {
                    let result = discover_topology_at(&mut socket.conn, &addr).await;
                    if result.is_ok() {
                        self.nodes.insert(addr.clone(), socket);
                    }
                    result
                }
                None => match self.connector().connect(&addr, false).await {
                    Ok(mut conn) => discover_topology_at(&mut conn, &addr).await,
                    Err(error) => Err(error),
                },
            };
            match result {
                Ok(topology) if topology.master_addrs().is_empty() => {
                    last_error = RedisError::Redis(format!(
                        "cluster topology refresh: {addr} reported no slot owners"
                    ));
                }
                Ok(topology) => return Ok(topology),
                Err(error) => {
                    tracing::debug!(addr, %error, "cluster: node unreachable during topology refresh");
                    last_error = error;
                }
            }
        }
        Err(last_error)
    }
}

/// Node addresses as strings, without duplicates, in first-seen order.
fn dedup_node_addrs(addrs: Vec<&NodeAddr>) -> Vec<String> {
    let mut out: Vec<String> = Vec::with_capacity(addrs.len());
    for addr in addrs {
        let addr = addr.addr_string();
        if !out.contains(&addr) {
            out.push(addr);
        }
    }
    out
}

impl redis_tower::RedisExecutor for ClusterConnection {
    fn execute<Cmd: redis_tower_core::Command>(
        &mut self,
        cmd: Cmd,
    ) -> impl std::future::Future<Output = Result<Cmd::Response, redis_tower_core::RedisError>> + Send
    {
        ClusterConnection::execute(self, cmd)
    }
}

/// Slot-pinned WATCH/MULTI/EXEC for the exclusive cluster connection.
///
/// Every key is validated before a node connection is touched. Transactions
/// with keys from different hash slots are rejected client-side, while same-
/// slot transactions are sent in their entirety to that slot's master. The
/// exchange is never replayed after an ambiguous transport failure or cluster
/// redirect. [`redis_tower::Transaction::watch`] can protect a body that is
/// already known in the same preflighted, pinned exchange. The closure-based
/// `redis_tower::transaction` helpers are intentionally unavailable: their
/// standalone WATCH/read/build sequence cannot reserve one cluster node
/// connection safely, so read/compute/build optimistic locking is unsupported.
impl redis_tower::TransactionExecutor for ClusterConnection {
    const SUPPORTS_TRANSACTION_RETRY: bool = false;

    fn execute_transaction(
        &mut self,
        watch_frames: Vec<Frame>,
        command_frames: Vec<Frame>,
    ) -> impl Future<Output = Result<Option<Vec<Frame>>, RedisError>> + Send {
        let mut transaction_frames =
            Vec::with_capacity(watch_frames.len().saturating_add(command_frames.len()));
        transaction_frames.extend(watch_frames.iter().cloned());
        transaction_frames.extend(command_frames.iter().cloned());
        let slot = key_extractor::common_slot(&transaction_frames)
            .map_err(|error| RedisError::Redis(error.to_string()));

        async move {
            watch_frames
                .iter()
                .chain(&command_frames)
                .try_for_each(reject_nonzero_select)?;
            let slot = slot?;
            let mut node = self.transaction_node(slot)?;
            if let Err(error) = self.ensure_connection(&node, false).await {
                // No WATCH or transaction frame has reached a server yet.
                if self.max_redirects == 0 || !is_node_connection_error(&error) {
                    return Err(error);
                }
                node = self.repair_master(slot, &node).await.ok_or(error)?;
            }
            let result = self
                .execute_transaction_on_node(&node, watch_frames, command_frames)
                .await;

            // A transaction is never replayed: after WATCH or MULTI reaches
            // Redis, a retry could violate optimistic-locking or duplicate an
            // applied write. A MOVED response is nevertheless authoritative
            // topology feedback, so patch that one slot for a freshly built
            // future transaction before surfacing the original error.
            if let Err(RedisError::Redis(message)) = &result {
                let redirect = Frame::Error(message.clone().into());
                if let Some(Redirect::Moved { slot, addr }) =
                    parse_redirect(&redirect).map(|redirect| redirect.resolved_against(&node))
                {
                    let addr = self.remap_addr(&addr);
                    self.update_slot_owner(slot, &addr);
                }
            }

            result
        }
    }
}

// Note: Service::call routes to the correct node but does NOT handle
// MOVED/ASK redirects. Use `execute()` for full redirect handling.
// The Service impl enables Tower middleware composition (caching, timeouts).
impl<Cmd: Command + 'static> tower_service::Service<Cmd> for ClusterConnection {
    type Response = Cmd::Response;
    type Error = RedisError;
    type Future = Pin<Box<dyn Future<Output = Result<Cmd::Response, RedisError>> + Send>>;

    /// Cluster poll_ready returns Ready because the target node is not known
    /// until `call` inspects the command's key. Per-node readiness is checked
    /// implicitly when the inner connection's call is invoked.
    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, cmd: Cmd) -> Self::Future {
        let cmd_frame = cmd.to_frame();
        if let Err(error) = reject_nonzero_select(&cmd_frame) {
            return Box::pin(async move { Err(error) });
        }
        // This future cannot borrow the connection to drive a fan-out. Never
        // acknowledge a cluster-wide mutation after sending it to one node.
        if node_scope::fan_out(&cmd_frame).is_some() {
            return Box::pin(async {
                Err(RedisError::Redis(
                    "cluster: use ClusterConnection::execute for node-scoped commands".into(),
                ))
            });
        }
        let route = match self.route_command(&cmd_frame, RoutingSockets::Connected) {
            Ok(route) => route,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        let attempt = route.replica.clone().map(|replica| {
            ReplicaRoutingAttempt::new(Arc::clone(&self.read_routing), Some(replica))
        });

        // Service::call cannot reconnect, so a socket opened for the other role
        // is treated like a missing one.
        let wants_readonly = route.replica.is_some();
        match self
            .nodes
            .get_mut(&route.addr)
            .filter(|socket| socket.readonly == wants_readonly)
        {
            Some(socket) => {
                let future =
                    <RedisConnection as tower_service::Service<Cmd>>::call(&mut socket.conn, cmd);
                Box::pin(async move {
                    let result = future.await;
                    if let Some(attempt) = attempt {
                        match replica_outcome_for_result(&result) {
                            Some(outcome) => attempt.finish(outcome),
                            None => attempt.discard(),
                        }
                    }
                    result
                })
            }
            None => Box::pin(async move {
                let result = Err(RedisError::ConnectionClosed);
                if let Some(attempt) = attempt {
                    attempt.finish(ReplicaRoutingOutcome::Failure);
                }
                result
            }),
        }
    }
}

pub(crate) fn replica_unavailable(slot: u16) -> RedisError {
    RedisError::Redis(format!(
        "cluster: ReadPreference::Replica requires a connected replica for slot {slot}, but none is available"
    ))
}

pub(crate) fn strict_replica_read_slot(
    read_preference: ReadPreference,
    frame: &Frame,
) -> Option<u16> {
    if read_preference == ReadPreference::Replica && key_extractor::is_readonly_command(frame) {
        key_extractor::extract_key(frame).map(slot_for_key)
    } else {
        None
    }
}

/// Parse a MOVED or ASK redirect from an error frame.
pub(crate) fn parse_redirect(frame: &Frame) -> Option<Redirect> {
    let error_msg = match frame {
        Frame::Error(e) => String::from_utf8_lossy(e),
        _ => return None,
    };

    let parts: Vec<&str> = error_msg.splitn(3, ' ').collect();
    if parts.len() != 3 {
        return None;
    }

    // A slot outside 0..16384 is not a redirect this client can follow.
    let slot = parts[1]
        .parse::<u16>()
        .ok()
        .filter(|slot| *slot < crate::slot::SLOT_COUNT);
    match parts[0] {
        "MOVED" => {
            let slot = slot?;
            Some(Redirect::Moved {
                slot,
                addr: parts[2].to_string(),
            })
        }
        "ASK" => {
            let slot = slot?;
            Some(Redirect::Ask {
                slot,
                addr: parts[2].to_string(),
            })
        }
        _ => None,
    }
}

/// A transient cluster error worth retrying within the redirect budget.
///
/// Unlike a hard command error (WRONGTYPE, etc.), these reflect a momentary
/// cluster state -- a slot mid-migration, an election window, or a node still
/// loading -- that typically clears on a short retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransientError {
    /// `TRYAGAIN`: a multi-key command spans a slot that is mid-migration.
    TryAgain,
    /// `CLUSTERDOWN`: the cluster cannot currently serve the request (election
    /// window, or a slot no node is serving). Worth a topology refresh.
    ClusterDown,
    /// `LOADING`: the target node is still loading its dataset into memory.
    Loading,
}

impl TransientError {
    /// Classify an error frame as a transient cluster error, if it is one.
    pub(crate) fn from_frame(frame: &Frame) -> Option<Self> {
        let Frame::Error(e) = frame else {
            return None;
        };
        let msg = String::from_utf8_lossy(e);
        match msg.split(' ').next() {
            Some("TRYAGAIN") => Some(Self::TryAgain),
            Some("CLUSTERDOWN") => Some(Self::ClusterDown),
            Some("LOADING") => Some(Self::Loading),
            _ => None,
        }
    }
}

/// A failed dial can mean the advertised owner is gone. A command timeout
/// alone says nothing about the topology or whether a write ran.
pub(crate) fn is_node_connection_error(error: &RedisError) -> bool {
    error.is_connection_error() || matches!(error, RedisError::ConnectTimeout)
}

/// Whether `frame` is a `READONLY` error: the node is a replica (or a master
/// demoted by a failover) and rejected a write before executing it.
pub(crate) fn is_readonly_reply(frame: &Frame) -> bool {
    match frame {
        Frame::Error(error) => error.starts_with(b"READONLY ") || error.as_ref() == b"READONLY",
        _ => false,
    }
}

/// Check a setup reply (`ASKING`, `READONLY`) is `OK`.
pub(crate) fn parse_setup_ok(frame: Frame, expected: &'static str) -> Result<(), RedisError> {
    match frame {
        Frame::SimpleString(value) if value.as_ref() == b"OK" => Ok(()),
        Frame::Error(error) => Err(RedisError::Redis(
            String::from_utf8_lossy(&error).into_owned(),
        )),
        other => Err(RedisError::UnexpectedResponse {
            expected,
            actual: format!("{other:?}"),
        }),
    }
}

/// Reject `SELECT` of any database but 0 before it reaches a node.
///
/// Redis Cluster has only database 0. On a server that accepts other
/// databases in cluster mode, a `SELECT` would switch one node's shared
/// connection -- every caller's traffic through it -- while other nodes stay
/// on database 0. `SELECT 0` is a no-op and still allowed.
pub(crate) fn reject_nonzero_select(frame: &Frame) -> Result<(), RedisError> {
    let Frame::Array(Some(items)) = frame else {
        return Ok(());
    };
    let is_select = matches!(
        items.first(),
        Some(Frame::BulkString(Some(name)) | Frame::SimpleString(name))
            if name.eq_ignore_ascii_case(b"SELECT")
    );
    let selects_zero = matches!(
        items.get(1),
        Some(Frame::BulkString(Some(db)) | Frame::SimpleString(db)) if db.as_ref() == b"0"
    );
    if is_select && !(items.len() == 2 && selects_zero) {
        return Err(RedisError::Redis(
            "ERR SELECT is not allowed in cluster mode: Redis Cluster has only database 0"
                .to_string(),
        ));
    }
    Ok(())
}

/// The server's error text as a [`RedisError::Redis`].
pub(crate) fn redis_error_from_reply(frame: &Frame) -> RedisError {
    match frame {
        Frame::Error(error) => RedisError::Redis(String::from_utf8_lossy(error).into_owned()),
        other => RedisError::UnexpectedResponse {
            expected: "error reply",
            actual: format!("{other:?}"),
        },
    }
}

/// Shared setup for every Redis Cluster node connection.
///
/// A fresh transport starts in RESP2 so an ACL-protected node can authenticate
/// before the requested protocol is negotiated. The same value is cloned into
/// multiplexed reconnect factories, keeping transport settings, credentials,
/// protocol selection, and replica setup identical on every connection path.
#[derive(Clone)]
pub(crate) struct ClusterNodeConnector {
    connection_config: ConnectionConfig,
    credentials: Option<Arc<dyn CredentialProvider>>,
    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    tls: Option<Arc<redis_tower_core::tls::TlsConfig>>,
}

impl ClusterNodeConnector {
    pub(crate) fn new(
        connection_config: ConnectionConfig,
        credentials: Option<Arc<dyn CredentialProvider>>,
        #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))] tls: Option<
            Arc<redis_tower_core::tls::TlsConfig>,
        >,
    ) -> Self {
        Self {
            connection_config,
            credentials,
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            tls,
        }
    }

    /// Open and initialize one master or replica connection.
    ///
    /// Setup order is transport/CLIENT SETINFO, AUTH, protocol negotiation,
    /// replayable connection setup, then READONLY for replica connections.
    pub(crate) async fn connect(
        &self,
        addr: &str,
        readonly: bool,
    ) -> Result<RedisConnection, RedisError> {
        // Connections begin in RESP2. Deferring the requested negotiation until
        // after AUTH prevents Auto from mistaking NOAUTH for an unsupported
        // HELLO and silently leaving protected cluster nodes in RESP2.
        let bootstrap_config = self
            .connection_config
            .clone()
            .with_setup(Default::default())
            .with_protocol(ProtocolVersion::Resp2);

        #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
        let conn = match self.tls.as_deref() {
            Some(tls) => {
                let hostname = tls_server_name(addr);
                RedisConnection::connect_tls_with_config(addr, hostname, tls, &bootstrap_config)
                    .await?
            }
            None => RedisConnection::connect_with_config(addr, &bootstrap_config).await?,
        };
        #[cfg(not(any(feature = "tls-rustls", feature = "tls-native-tls")))]
        let conn = RedisConnection::connect_with_config(addr, &bootstrap_config).await?;

        self.finish_setup(conn, readonly).await
    }

    async fn finish_setup(
        &self,
        mut conn: RedisConnection,
        readonly: bool,
    ) -> Result<RedisConnection, RedisError> {
        if let Some(provider) = self.credentials.as_deref() {
            authenticate_with_refresh(&mut conn, provider).await?;
        }
        conn.negotiate_protocol(self.connection_config.protocol())
            .await?;
        conn.apply_setup(self.connection_config.setup()).await?;

        if readonly {
            let responses = conn
                .execute_pipeline(vec![array(vec![bulk("READONLY")])])
                .await?;
            if let Some(Frame::Error(ref error)) = responses.into_iter().next() {
                return Err(RedisError::Redis(
                    String::from_utf8_lossy(error).into_owned(),
                ));
            }
        }

        Ok(conn)
    }
}

#[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
fn tls_server_name(addr: &str) -> &str {
    let host = addr.rsplit_once(':').map(|(host, _)| host).unwrap_or(addr);
    host.strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host)
}

/// Parse a Redis URL into a cluster seed address and an optional credential
/// provider, shared by both clients' `connect_url`. Returns the TLS flag so the
/// caller can wire it through its own (cfg-gated) builder.
///
/// `redis://[user:pass@]host:port` -> AUTH credentials from the URL;
/// `rediss://` sets `tls = true`. Unix-socket URLs are rejected (a cluster
/// needs reachable TCP seed nodes).
pub(crate) fn parse_cluster_url(
    url: &str,
) -> Result<(String, Option<StaticCredentials>, bool), RedisError> {
    let parsed = parse_redis_url(url)?;
    if parsed.unix {
        return Err(RedisError::InvalidUrl(
            "unix socket URLs are not supported for cluster connections".to_string(),
        ));
    }
    // Every cluster node has only database 0, so a `/db` path cannot be
    // honored; ignoring it would silently use database 0.
    if let Some(database) = parsed.database
        && database != 0
    {
        return Err(RedisError::InvalidUrl(format!(
            "Redis Cluster has only database 0; remove /{database} from the URL"
        )));
    }
    let seed = format!("{}:{}", parsed.host, parsed.port);
    let credentials = parsed.password.map(|password| match parsed.username {
        // ACL user (`redis://user:pass@`) vs legacy password-only
        // (`redis://:pass@`, the `requirepass` case).
        Some(user) if !user.is_empty() => StaticCredentials::new(user, password),
        _ => StaticCredentials::password(password),
    });
    Ok((seed, credentials, parsed.tls))
}

/// Build the default TLS config for a `rediss://` URL: rustls when available
/// (validating against the system roots with a webpki-roots fallback -- the
/// modern, Cloud-friendly default), otherwise native-tls. For a custom config,
/// use the builder's `.tls()`.
#[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
pub(crate) fn default_url_tls() -> redis_tower_core::tls::TlsConfig {
    #[cfg(feature = "tls-rustls")]
    {
        redis_tower_core::tls::TlsConfig::default_rustls()
    }
    #[cfg(all(not(feature = "tls-rustls"), feature = "tls-native-tls"))]
    {
        redis_tower_core::tls::TlsConfig::default_native_tls()
    }
}

/// Error for a `rediss://` URL when no TLS feature is enabled.
#[cfg(not(any(feature = "tls-rustls", feature = "tls-native-tls")))]
pub(crate) fn tls_feature_required() -> RedisError {
    RedisError::InvalidUrl(
        "rediss:// requires the `tls-rustls` or `tls-native-tls` feature".to_string(),
    )
}

/// Remap all node addresses in a topology to use a specific host.
pub(crate) fn remap_topology(topology: &mut ClusterTopology, host: &str) {
    for range in topology.slot_ranges_mut() {
        range.master.host = host.to_string();
        for replica in &mut range.replicas {
            replica.host = host.to_string();
        }
    }
}

/// Remap node addresses in a topology using an address map.
///
/// Each key in `map` is `"internal_host:port"` and the value is
/// `"external_host:port"`. Only matching addresses are remapped.
pub(crate) fn remap_topology_with_map(
    topology: &mut ClusterTopology,
    map: &HashMap<String, String>,
) {
    for range in topology.slot_ranges_mut() {
        remap_node_addr(&mut range.master, map);
        for replica in &mut range.replicas {
            remap_node_addr(replica, map);
        }
    }
}

/// Remap a single `NodeAddr` if it matches an entry in the address map.
fn remap_node_addr(node: &mut NodeAddr, map: &HashMap<String, String>) {
    let key = node.addr_string();
    if let Some(mapped) = map.get(&key)
        && let Some((host, port_str)) = mapped.rsplit_once(':')
        && let Ok(port) = port_str.parse::<u16>()
    {
        node.host = host.to_string();
        node.port = port;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::topology::SlotRange;
    use bytes::Bytes;
    #[cfg(unix)]
    use futures::{SinkExt, StreamExt};
    #[cfg(unix)]
    use redis_tower_commands::Set;
    use redis_tower_commands::{Get, Ping};
    use redis_tower_core::{RedisStream, WithDeadline};
    #[cfg(unix)]
    use redis_tower_protocol::RespCodec;
    #[cfg(unix)]
    use std::sync::Mutex;
    #[cfg(unix)]
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;
    #[cfg(unix)]
    use tokio::io::AsyncWriteExt;
    #[cfg(unix)]
    use tokio_util::codec::Framed;

    #[test]
    fn connection_failures_include_dial_timeouts_but_not_command_timeouts() {
        assert!(is_node_connection_error(&RedisError::ConnectionClosed));
        assert!(is_node_connection_error(&RedisError::ConnectTimeout));
        assert!(!is_node_connection_error(&RedisError::CommandTimeout));
    }

    #[cfg(unix)]
    fn command_name(frame: &Frame) -> &[u8] {
        let Frame::Array(Some(parts)) = frame else {
            panic!("expected command array, got {frame:?}");
        };
        let Some(Frame::BulkString(Some(command))) = parts.first() else {
            panic!("expected bulk-string command name, got {frame:?}");
        };
        command.as_ref()
    }

    #[cfg(unix)]
    struct RefreshingProvider {
        refreshes: Arc<AtomicUsize>,
    }

    #[cfg(unix)]
    impl CredentialProvider for RefreshingProvider {
        fn get_credentials(
            &self,
        ) -> Pin<Box<dyn Future<Output = Result<Credentials, RedisError>> + Send>> {
            Box::pin(async { Ok(Credentials::password("stale")) })
        }

        fn force_refresh(
            &self,
        ) -> Pin<Box<dyn Future<Output = Result<Credentials, RedisError>> + Send>> {
            self.refreshes.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(Credentials::password("fresh")) })
        }
    }

    #[cfg(unix)]
    fn topology_for_addr(addr: &str, start: u16, end: u16) -> ClusterTopology {
        let (host, port) = addr.rsplit_once(':').unwrap();
        ClusterTopology::new(vec![SlotRange {
            start,
            end,
            master: NodeAddr {
                host: host.to_string(),
                port: port.parse().unwrap(),
            },
            replicas: Vec::new(),
        }])
    }

    #[cfg(unix)]
    fn cluster_over_stream(
        addr: &str,
        client: tokio::net::UnixStream,
        topology: ClusterTopology,
    ) -> ClusterConnection {
        let mut cluster = ClusterConnection::empty_for_test();
        cluster.default_node = addr.to_string();
        cluster.topology = topology;
        cluster.nodes.insert(
            addr.to_string(),
            NodeSocket::master(RedisConnection::from_stream(RedisStream::Unix(client))),
        );
        cluster
    }

    #[cfg(unix)]
    async fn assert_no_wire_request(server: &mut tokio::net::UnixStream) {
        let mut bytes = [0u8; 128];
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(25),
                server.read(&mut bytes),
            )
            .await
            .is_err(),
            "command unexpectedly reached the cluster node"
        );
    }

    #[cfg(unix)]
    async fn read_until_contains(server: &mut tokio::net::UnixStream, needle: &[u8]) {
        let mut received = Vec::new();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let mut bytes = [0u8; 256];
                let count = server.read(&mut bytes).await.unwrap();
                assert!(count > 0, "connection closed before {needle:?} arrived");
                received.extend_from_slice(&bytes[..count]);
                if received
                    .windows(needle.len())
                    .any(|window| window == needle)
                {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {needle:?}"));
    }

    #[cfg(unix)]
    struct RecordingRouting {
        calls: Arc<AtomicUsize>,
        candidates: Arc<Mutex<Vec<NodeAddr>>>,
    }

    #[cfg(unix)]
    impl ReadRoutingStrategy for RecordingRouting {
        fn select_replica<'a>(&self, _slot: u16, replicas: &'a [NodeAddr]) -> Option<&'a NodeAddr> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            replicas.clone_into(&mut self.candidates.lock().unwrap());
            replicas.first()
        }
    }

    #[cfg(unix)]
    struct OutcomeRecordingRouting {
        outcomes: Arc<Mutex<Vec<(NodeAddr, ReplicaRoutingOutcome)>>>,
    }

    #[cfg(unix)]
    impl ReadRoutingStrategy for OutcomeRecordingRouting {
        fn select_replica<'a>(&self, _slot: u16, replicas: &'a [NodeAddr]) -> Option<&'a NodeAddr> {
            replicas.first()
        }

        fn record_outcome(
            &self,
            replica: &NodeAddr,
            _latency: std::time::Duration,
            outcome: ReplicaRoutingOutcome,
        ) {
            self.outcomes
                .lock()
                .unwrap()
                .push((replica.clone(), outcome));
        }
    }

    #[tokio::test]
    async fn already_expired_command_never_reaches_direct_node() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket_addr = listener.local_addr().unwrap();
        let client = tokio::net::TcpStream::connect(socket_addr).await.unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        drop(listener);

        let addr = socket_addr.to_string();
        let mut cluster = ClusterConnection::empty_for_test();
        cluster.default_node = addr.clone();
        cluster.nodes.insert(
            addr.clone(),
            NodeSocket::master(RedisConnection::from_stream(RedisStream::Tcp(client))),
        );

        let result = cluster
            .execute(WithDeadline::new(
                Ping::new(),
                tokio::time::Instant::now() - std::time::Duration::from_millis(1),
            ))
            .await;

        assert!(matches!(result, Err(RedisError::CommandTimeout)));
        assert!(
            cluster.nodes.contains_key(&addr),
            "an expired command must not check out its node connection"
        );
        let mut bytes = [0u8; 128];
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(25),
                server.read(&mut bytes),
            )
            .await
            .is_err(),
            "an already-expired command reached the cluster node"
        );
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn zero_redirect_budget_still_makes_the_initial_attempt() {
        let addr = "127.0.0.1:7000";
        let (client, mut server) = tokio::net::UnixStream::pair().unwrap();
        let mut cluster = cluster_over_stream(addr, client, topology_for_addr(addr, 0, 16_383));
        cluster.max_redirects = 0;

        let server_task = tokio::spawn(async move {
            read_until_contains(&mut server, b"PING").await;
            server.write_all(b"+PONG\r\n").await.unwrap();
        });

        assert_eq!(cluster.execute(Ping::new()).await.unwrap(), "PONG");
        server_task.await.unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn strict_replica_without_replica_never_reaches_direct_master() {
        let addr = "127.0.0.1:7000";
        let (client, mut server) = tokio::net::UnixStream::pair().unwrap();
        let mut cluster = cluster_over_stream(addr, client, topology_for_addr(addr, 0, 16_383));
        cluster.read_preference = ReadPreference::Replica;
        let slot = slot_for_key(b"foo");

        let error = cluster
            .execute(Get::new("foo"))
            .await
            .expect_err("strict Replica unexpectedly fell back to the master");

        assert!(
            error.to_string().contains(&format!(
                "ReadPreference::Replica requires a connected replica for slot {slot}"
            )),
            "unexpected routing error: {error}"
        );

        let service_error = tower_service::Service::call(&mut cluster, Get::new("foo"))
            .await
            .expect_err("strict Replica Service::call unexpectedly used the master");
        assert!(
            service_error.to_string().contains(&format!(
                "ReadPreference::Replica requires a connected replica for slot {slot}"
            )),
            "unexpected Service::call routing error: {service_error}"
        );
        assert!(cluster.nodes.contains_key(addr));
        assert_no_wire_request(&mut server).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn prefer_replica_without_replica_falls_back_to_direct_master() {
        let addr = "127.0.0.1:7000";
        let (client, mut server) = tokio::net::UnixStream::pair().unwrap();
        let mut cluster = cluster_over_stream(addr, client, topology_for_addr(addr, 0, 16_383));
        cluster.read_preference = ReadPreference::PreferReplica;

        let server_task = tokio::spawn(async move {
            read_until_contains(&mut server, b"GET").await;
            server.write_all(b"$5\r\nvalue\r\n").await.unwrap();
        });

        assert_eq!(
            cluster.execute(Get::new("foo")).await.unwrap(),
            Some(Bytes::from_static(b"value"))
        );
        server_task.await.unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn service_prefers_a_connected_master_over_a_missing_replica() {
        let addr = "127.0.0.1:7000";
        let (client, mut server) = tokio::net::UnixStream::pair().unwrap();
        let mut topology = topology_for_addr(addr, 0, 16_383);
        topology.slot_ranges_mut()[0].replicas.push(NodeAddr {
            host: "127.0.0.1".into(),
            port: 7001,
        });
        let mut cluster = cluster_over_stream(addr, client, topology);
        cluster.read_preference = ReadPreference::PreferReplica;
        let reply = tokio::spawn(async move {
            read_until_contains(&mut server, b"GET").await;
            server.write_all(b"$5\r\nvalue\r\n").await.unwrap();
        });
        let result = tower_service::Service::call(&mut cluster, Get::new("foo")).await;
        assert_eq!(result.unwrap(), Some(Bytes::from_static(b"value")));
        reply.await.unwrap();
        cluster.read_preference = ReadPreference::Replica;
        let error = tower_service::Service::call(&mut cluster, Get::new("foo"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("requires a connected replica"));
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn strict_replica_skips_replica_in_reconnect_backoff_on_direct_connection() {
        let master_addr = "127.0.0.1:7000";
        let connected_replica_addr = "127.0.0.1:7002";
        let (master_client, mut master_server) = tokio::net::UnixStream::pair().unwrap();
        let (replica_client, mut replica_server) = tokio::net::UnixStream::pair().unwrap();
        let connected_replica = NodeAddr {
            host: "127.0.0.1".to_string(),
            port: 7002,
        };
        let mut topology = topology_for_addr(master_addr, 0, 16_383);
        topology.slot_ranges_mut()[0].replicas = vec![
            NodeAddr {
                host: "127.0.0.1".to_string(),
                port: 7001,
            },
            connected_replica.clone(),
        ];
        let mut cluster = cluster_over_stream(master_addr, master_client, topology);
        cluster.nodes.insert(
            connected_replica_addr.to_string(),
            NodeSocket::replica(RedisConnection::from_stream(RedisStream::Unix(
                replica_client,
            ))),
        );
        cluster.read_preference = ReadPreference::Replica;
        // 7001 has no socket and its last reconnect failed.
        cluster.note_replica_reconnect_failure("127.0.0.1:7001");
        let routing_calls = Arc::new(AtomicUsize::new(0));
        let routing_candidates = Arc::new(Mutex::new(Vec::new()));
        cluster.read_routing = Arc::new(RecordingRouting {
            calls: Arc::clone(&routing_calls),
            candidates: Arc::clone(&routing_candidates),
        });

        let replica_task = tokio::spawn(async move {
            read_until_contains(&mut replica_server, b"GET").await;
            replica_server
                .write_all(b"$7\r\nreplica\r\n")
                .await
                .unwrap();
        });

        assert_eq!(
            cluster.execute(Get::new("foo")).await.unwrap(),
            Some(Bytes::from_static(b"replica"))
        );
        replica_task.await.unwrap();
        assert_no_wire_request(&mut master_server).await;
        assert_eq!(routing_calls.load(Ordering::SeqCst), 1);
        assert_eq!(*routing_candidates.lock().unwrap(), vec![connected_replica]);
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn direct_replica_deadline_records_a_health_failure() {
        let master_addr = "127.0.0.1:7000";
        let replica_addr = "127.0.0.1:7001";
        let (master_client, mut master_server) = tokio::net::UnixStream::pair().unwrap();
        let (replica_client, mut replica_server) = tokio::net::UnixStream::pair().unwrap();
        let replica = NodeAddr::new("127.0.0.1", 7001);
        let mut topology = topology_for_addr(master_addr, 0, 16_383);
        topology.slot_ranges_mut()[0].replicas = vec![replica.clone()];
        let mut cluster = cluster_over_stream(master_addr, master_client, topology);
        cluster.nodes.insert(
            replica_addr.to_string(),
            NodeSocket::replica(RedisConnection::from_stream(RedisStream::Unix(
                replica_client,
            ))),
        );
        cluster.read_preference = ReadPreference::Replica;
        let outcomes = Arc::new(Mutex::new(Vec::new()));
        cluster.read_routing = Arc::new(OutcomeRecordingRouting {
            outcomes: Arc::clone(&outcomes),
        });

        let replica_task = tokio::spawn(async move {
            read_until_contains(&mut replica_server, b"GET").await;
            futures::future::pending::<()>().await;
        });
        let error = cluster
            .execute(WithDeadline::new(
                Get::new("foo"),
                tokio::time::Instant::now() + std::time::Duration::from_millis(25),
            ))
            .await
            .expect_err("replica read unexpectedly completed without a response");

        assert!(matches!(error, RedisError::CommandTimeout));
        assert_eq!(
            *outcomes.lock().unwrap(),
            vec![(replica, ReplicaRoutingOutcome::Failure)]
        );
        assert_no_wire_request(&mut master_server).await;
        replica_task.abort();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn strict_replica_redirects_never_reach_direct_master() {
        for redirect_kind in ["MOVED", "ASK"] {
            let master_addr = "127.0.0.1:7000";
            let replica_addr = "127.0.0.1:7001";
            let (master_client, mut master_server) = tokio::net::UnixStream::pair().unwrap();
            let (replica_client, mut replica_server) = tokio::net::UnixStream::pair().unwrap();
            let mut topology = topology_for_addr(master_addr, 0, 16_383);
            topology.slot_ranges_mut()[0].replicas = vec![NodeAddr {
                host: "127.0.0.1".to_string(),
                port: 7001,
            }];
            let mut cluster = cluster_over_stream(master_addr, master_client, topology);
            cluster.nodes.insert(
                replica_addr.to_string(),
                NodeSocket::replica(RedisConnection::from_stream(RedisStream::Unix(
                    replica_client,
                ))),
            );
            cluster.read_preference = ReadPreference::Replica;
            cluster.read_routing = Arc::new(FirstReplicaRouting);
            let slot = slot_for_key(b"foo");
            let redirect = format!("-{redirect_kind} {slot} {master_addr}\r\n");

            let replica_task = tokio::spawn(async move {
                read_until_contains(&mut replica_server, b"GET").await;
                replica_server.write_all(redirect.as_bytes()).await.unwrap();
            });

            let error = cluster
                .execute(Get::new("foo"))
                .await
                .expect_err("strict Replica followed a redirect to the master");
            assert!(
                error.to_string().contains(&format!(
                    "ReadPreference::Replica requires a connected replica for slot {slot}"
                )),
                "unexpected {redirect_kind} routing error: {error}"
            );
            replica_task.await.unwrap();
            assert_no_wire_request(&mut master_server).await;
        }
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn strict_replica_still_routes_direct_writes_to_master() {
        let addr = "127.0.0.1:7000";
        let (client, mut server) = tokio::net::UnixStream::pair().unwrap();
        let mut cluster = cluster_over_stream(addr, client, topology_for_addr(addr, 0, 16_383));
        cluster.read_preference = ReadPreference::Replica;

        let server_task = tokio::spawn(async move {
            read_until_contains(&mut server, b"SET").await;
            server.write_all(b"+OK\r\n").await.unwrap();
        });

        cluster.execute(Set::new("foo", "value")).await.unwrap();
        server_task.await.unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn one_redirect_budget_follows_one_moved_reply() {
        let source_addr = "127.0.0.1:7000";
        let target_addr = "127.0.0.1:7001";
        let (source_client, mut source_server) = tokio::net::UnixStream::pair().unwrap();
        let (target_client, mut target_server) = tokio::net::UnixStream::pair().unwrap();
        let mut cluster = cluster_over_stream(
            source_addr,
            source_client,
            topology_for_addr(source_addr, 0, 16_383),
        );
        cluster.nodes.insert(
            target_addr.to_string(),
            NodeSocket::master(RedisConnection::from_stream(RedisStream::Unix(
                target_client,
            ))),
        );
        cluster.max_redirects = 1;
        let slot = slot_for_key(b"foo");

        let source_task = tokio::spawn(async move {
            read_until_contains(&mut source_server, b"GET").await;
            source_server
                .write_all(format!("-MOVED {slot} {target_addr}\r\n").as_bytes())
                .await
                .unwrap();
        });
        let target_task = tokio::spawn(async move {
            read_until_contains(&mut target_server, b"GET").await;
            target_server.write_all(b"$5\r\nvalue\r\n").await.unwrap();
        });

        assert_eq!(
            cluster.execute(Get::new("foo")).await.unwrap(),
            Some(Bytes::from_static(b"value"))
        );
        source_task.await.unwrap();
        target_task.await.unwrap();
    }

    #[tokio::test]
    async fn deadline_quarantines_direct_node_with_unread_response() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket_addr = listener.local_addr().unwrap();
        let client = tokio::net::TcpStream::connect(socket_addr).await.unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        drop(listener);

        let server_task = tokio::spawn(async move {
            let mut request = [0u8; 128];
            let received = server.read(&mut request).await.unwrap();
            assert!(received > 0, "client never wrote the timed command");

            // The timeout must drop, rather than return, the checked-out node
            // connection. That makes the peer observe EOF without replying.
            assert_eq!(server.read(&mut request).await.unwrap(), 0);
        });

        let addr = socket_addr.to_string();
        let mut cluster = ClusterConnection::empty_for_test();
        cluster.default_node = addr.clone();
        cluster.nodes.insert(
            addr.clone(),
            NodeSocket::master(RedisConnection::from_stream(RedisStream::Tcp(client))),
        );

        let result = cluster
            .execute(WithDeadline::after(
                Ping::new(),
                std::time::Duration::from_millis(25),
            ))
            .await;

        assert!(matches!(result, Err(RedisError::CommandTimeout)));
        assert!(
            !cluster.nodes.contains_key(&addr),
            "a socket with an unread response must not return to the node map"
        );
        tokio::time::timeout(std::time::Duration::from_secs(1), server_task)
            .await
            .expect("quarantined socket did not close")
            .unwrap();
    }

    #[tokio::test]
    async fn io_error_quarantines_direct_node_with_partial_exchange() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket_addr = listener.local_addr().unwrap();
        let client = tokio::net::TcpStream::connect(socket_addr).await.unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        drop(listener);

        let server_task = tokio::spawn(async move {
            let mut request = [0u8; 128];
            let received = server.read(&mut request).await.unwrap();
            assert!(received > 0, "client never wrote the command");
            // Close without replying, simulating an exchange that may have
            // been applied server-side but cannot leave this socket aligned.
        });

        let addr = socket_addr.to_string();
        let mut cluster = ClusterConnection::empty_for_test();
        cluster.default_node = addr.clone();
        cluster.nodes.insert(
            addr.clone(),
            NodeSocket::master(RedisConnection::from_stream(RedisStream::Tcp(client))),
        );

        let result = cluster.execute(Ping::new()).await;

        assert!(result.is_err());
        assert!(
            !cluster.nodes.contains_key(&addr),
            "a socket from a failed exchange must not return to the node map"
        );
        server_task.await.unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn transaction_rejects_watch_body_cross_slot_before_wire_io() {
        let addr = "127.0.0.1:7000";
        let (client, mut server) = tokio::net::UnixStream::pair().unwrap();
        let mut cluster = cluster_over_stream(addr, client, topology_for_addr(addr, 0, 16_383));

        let result = <ClusterConnection as redis_tower::TransactionExecutor>::execute_transaction(
            &mut cluster,
            vec![array(vec![bulk("WATCH"), bulk("foo")])],
            vec![array(vec![bulk("SET"), bulk("hello"), bulk("value")])],
        )
        .await;

        let error = result.expect_err("mixed-slot transaction unexpectedly executed");
        assert!(error.to_string().contains("CROSSSLOT"));
        assert!(cluster.nodes.contains_key(addr));
        assert_no_wire_request(&mut server).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn keyed_transaction_fails_closed_when_slot_is_unmapped() {
        let addr = "127.0.0.1:7000";
        let (client, mut server) = tokio::net::UnixStream::pair().unwrap();
        let mut cluster = cluster_over_stream(addr, client, topology_for_addr(addr, 0, 0));
        let slot = slot_for_key(b"foo");
        assert_ne!(slot, 0);

        let result = <ClusterConnection as redis_tower::TransactionExecutor>::execute_transaction(
            &mut cluster,
            Vec::new(),
            vec![array(vec![bulk("SET"), bulk("foo"), bulk("value")])],
        )
        .await;

        let error = result.expect_err("unmapped transaction fell back to the default node");
        assert!(
            error.to_string().contains(&format!(
                "CLUSTERDOWN no known master owns transaction slot {slot}"
            )),
            "unexpected unmapped-slot error: {error}"
        );
        assert!(cluster.nodes.contains_key(addr));
        assert_no_wire_request(&mut server).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn transaction_moved_updates_topology_without_replay() {
        let source_addr = "127.0.0.1:7000";
        let target_addr = "127.0.0.1:7001";
        let (source_client, mut source_server) = tokio::net::UnixStream::pair().unwrap();
        let (target_client, mut target_server) = tokio::net::UnixStream::pair().unwrap();
        let mut cluster = cluster_over_stream(
            source_addr,
            source_client,
            topology_for_addr(source_addr, 0, 16_383),
        );
        cluster.nodes.insert(
            target_addr.to_string(),
            NodeSocket::master(RedisConnection::from_stream(RedisStream::Unix(
                target_client,
            ))),
        );
        let slot = slot_for_key(b"foo");
        let moved = format!("-MOVED {slot} {target_addr}\r\n");

        let server_task = tokio::spawn(async move {
            read_until_contains(&mut source_server, b"MULTI").await;
            source_server.write_all(b"+OK\r\n").await.unwrap();
            read_until_contains(&mut source_server, b"SET").await;
            source_server.write_all(moved.as_bytes()).await.unwrap();
            read_until_contains(&mut source_server, b"DISCARD").await;
            source_server.write_all(b"+OK\r\n").await.unwrap();
        });

        let result = <ClusterConnection as redis_tower::TransactionExecutor>::execute_transaction(
            &mut cluster,
            Vec::new(),
            vec![array(vec![bulk("SET"), bulk("foo"), bulk("value")])],
        )
        .await;

        let error = result.expect_err("MOVED transaction unexpectedly succeeded");
        assert!(error.to_string().contains("MOVED"));
        assert_eq!(
            cluster
                .topology
                .master_for_slot(slot)
                .expect("MOVED slot was not retained")
                .addr_string(),
            target_addr
        );
        assert!(
            !cluster.nodes.contains_key(source_addr),
            "errored transaction connection returned to the reusable node map"
        );
        server_task.await.unwrap();
        assert_no_wire_request(&mut target_server).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn cancelled_transaction_quarantines_checked_out_node() {
        let addr = "127.0.0.1:7000";
        let (client, mut server) = tokio::net::UnixStream::pair().unwrap();
        let mut cluster = cluster_over_stream(addr, client, topology_for_addr(addr, 0, 16_383));
        let server_task = tokio::spawn(async move {
            read_until_contains(&mut server, b"MULTI").await;
            let mut bytes = [0u8; 128];
            assert_eq!(
                server.read(&mut bytes).await.unwrap(),
                0,
                "cancelled transaction left its socket reusable"
            );
        });

        let result = tokio::time::timeout(
            std::time::Duration::from_millis(25),
            <ClusterConnection as redis_tower::TransactionExecutor>::execute_transaction(
                &mut cluster,
                Vec::new(),
                vec![array(vec![bulk("SET"), bulk("foo"), bulk("value")])],
            ),
        )
        .await;

        assert!(
            result.is_err(),
            "transaction unexpectedly received a response"
        );
        assert!(
            !cluster.nodes.contains_key(addr),
            "cancelled transaction returned its checked-out node to the map"
        );
        tokio::time::timeout(std::time::Duration::from_secs(1), server_task)
            .await
            .expect("quarantined transaction socket did not close")
            .unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn cluster_transaction_helper_rejects_before_watch_or_build() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let addr = "127.0.0.1:7000";
        let (client, mut server) = tokio::net::UnixStream::pair().unwrap();
        let mut cluster = cluster_over_stream(addr, client, topology_for_addr(addr, 0, 16_383));
        let build_called = Arc::new(AtomicBool::new(false));
        let build_flag = Arc::clone(&build_called);

        let result = redis_tower::transaction_with_retries(
            &mut cluster,
            ["foo"],
            0,
            async move |_conn: &mut ClusterConnection| {
                build_flag.store(true, Ordering::SeqCst);
                Ok(redis_tower::Transaction::new())
            },
        )
        .await;

        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("cluster accepted closure-based transaction helper"),
        };
        assert!(error.to_string().contains("transaction_with_retries()"));
        assert!(error.to_string().contains("Transaction::watch()"));
        assert!(!build_called.load(Ordering::SeqCst));
        assert!(cluster.nodes.contains_key(addr));
        assert_no_wire_request(&mut server).await;
    }

    #[test]
    fn parse_moved_redirect() {
        let frame = Frame::Error(Bytes::from("MOVED 3999 127.0.0.1:7001"));
        match parse_redirect(&frame) {
            Some(Redirect::Moved { slot, addr }) => {
                assert_eq!(slot, 3999);
                assert_eq!(addr, "127.0.0.1:7001");
            }
            other => panic!("expected Moved, got {other:?}"),
        }
    }

    #[test]
    fn parse_ask_redirect() {
        let frame = Frame::Error(Bytes::from("ASK 3999 127.0.0.1:7002"));
        match parse_redirect(&frame) {
            Some(Redirect::Ask { slot, addr }) => {
                assert_eq!(slot, 3999);
                assert_eq!(addr, "127.0.0.1:7002");
            }
            other => panic!("expected Ask, got {other:?}"),
        }
    }

    #[test]
    fn parse_non_redirect_error() {
        let frame = Frame::Error(Bytes::from("ERR unknown command"));
        assert!(parse_redirect(&frame).is_none());
    }

    #[test]
    fn parse_non_error_frame() {
        let frame = Frame::SimpleString(Bytes::from("OK"));
        assert!(parse_redirect(&frame).is_none());
    }

    // -- transient cluster error classification --

    #[test]
    fn transient_error_classifies_tryagain() {
        let frame = Frame::Error(Bytes::from(
            "TRYAGAIN Multiple keys request during rehashing",
        ));
        assert_eq!(
            TransientError::from_frame(&frame),
            Some(TransientError::TryAgain)
        );
    }

    #[test]
    fn transient_error_classifies_clusterdown() {
        let frame = Frame::Error(Bytes::from("CLUSTERDOWN The cluster is down"));
        assert_eq!(
            TransientError::from_frame(&frame),
            Some(TransientError::ClusterDown)
        );
    }

    #[test]
    fn transient_error_classifies_loading() {
        let frame = Frame::Error(Bytes::from(
            "LOADING Redis is loading the dataset in memory",
        ));
        assert_eq!(
            TransientError::from_frame(&frame),
            Some(TransientError::Loading)
        );
    }

    #[test]
    fn transient_error_ignores_hard_errors_and_redirects() {
        // Hard command errors are not transient.
        assert_eq!(
            TransientError::from_frame(&Frame::Error(Bytes::from("WRONGTYPE bad op"))),
            None
        );
        // MOVED/ASK are redirects, handled separately -- not transient retries.
        assert_eq!(
            TransientError::from_frame(&Frame::Error(Bytes::from("MOVED 3999 127.0.0.1:7001"))),
            None
        );
        // Non-error frames are never transient.
        assert_eq!(
            TransientError::from_frame(&Frame::SimpleString(Bytes::from("OK"))),
            None
        );
    }

    #[test]
    fn read_preference_default() {
        assert_eq!(ReadPreference::default(), ReadPreference::Master);
    }

    // -- remap_topology tests --

    fn make_topology() -> ClusterTopology {
        ClusterTopology::new(vec![
            SlotRange {
                start: 0,
                end: 5460,
                master: NodeAddr {
                    host: "10.0.0.1".to_string(),
                    port: 7000,
                },
                replicas: vec![NodeAddr {
                    host: "10.0.0.4".to_string(),
                    port: 7003,
                }],
            },
            SlotRange {
                start: 5461,
                end: 10922,
                master: NodeAddr {
                    host: "10.0.0.2".to_string(),
                    port: 7001,
                },
                replicas: vec![],
            },
            SlotRange {
                start: 10923,
                end: 16383,
                master: NodeAddr {
                    host: "10.0.0.3".to_string(),
                    port: 7002,
                },
                replicas: vec![NodeAddr {
                    host: "10.0.0.5".to_string(),
                    port: 7004,
                }],
            },
        ])
    }

    #[test]
    fn remap_topology_changes_all_hosts() {
        let mut topo = make_topology();
        remap_topology(&mut topo, "127.0.0.1");

        for range in topo.slot_ranges() {
            assert_eq!(range.master.host, "127.0.0.1");
            for replica in &range.replicas {
                assert_eq!(replica.host, "127.0.0.1");
            }
        }
    }

    #[test]
    fn remap_topology_preserves_ports() {
        let mut topo = make_topology();
        remap_topology(&mut topo, "localhost");

        assert_eq!(topo.slot_ranges()[0].master.port, 7000);
        assert_eq!(topo.slot_ranges()[1].master.port, 7001);
        assert_eq!(topo.slot_ranges()[2].master.port, 7002);
    }

    // -- remap_addr tests --

    #[test]
    fn remap_addr_with_override() {
        let conn = ClusterConnection {
            nodes: HashMap::new(),
            topology: make_topology(),
            default_node: String::new(),
            seed_addr: String::new(),
            replica_backoff: HashMap::new(),
            last_master_repair: None,
            replica_refresh: None,
            host_override: Some("127.0.0.1".to_string()),
            address_map: None,
            read_preference: ReadPreference::Master,
            read_routing: Arc::new(RoundRobinRouting::new()),
            max_redirects: MAX_REDIRECTS,
            credentials: None,
            connection_config: ConnectionConfig::default(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            tls: None,
        };
        assert_eq!(conn.remap_addr("10.0.0.1:7000"), "127.0.0.1:7000");
    }

    #[test]
    fn remap_addr_without_override() {
        let conn = ClusterConnection {
            nodes: HashMap::new(),
            topology: make_topology(),
            default_node: String::new(),
            seed_addr: String::new(),
            replica_backoff: HashMap::new(),
            last_master_repair: None,
            replica_refresh: None,
            host_override: None,
            address_map: None,
            read_preference: ReadPreference::Master,
            read_routing: Arc::new(RoundRobinRouting::new()),
            max_redirects: MAX_REDIRECTS,
            credentials: None,
            connection_config: ConnectionConfig::default(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            tls: None,
        };
        assert_eq!(conn.remap_addr("10.0.0.1:7000"), "10.0.0.1:7000");
    }

    #[test]
    fn remap_addr_with_address_map() {
        let mut map = HashMap::new();
        map.insert(
            "10.0.0.1:7000".to_string(),
            "ext1.example.com:17000".to_string(),
        );
        map.insert(
            "10.0.0.2:7001".to_string(),
            "ext2.example.com:17001".to_string(),
        );

        let conn = ClusterConnection {
            nodes: HashMap::new(),
            topology: make_topology(),
            default_node: String::new(),
            seed_addr: String::new(),
            replica_backoff: HashMap::new(),
            last_master_repair: None,
            replica_refresh: None,
            host_override: None,
            address_map: Some(map),
            read_preference: ReadPreference::Master,
            read_routing: Arc::new(RoundRobinRouting::new()),
            max_redirects: MAX_REDIRECTS,
            credentials: None,
            connection_config: ConnectionConfig::default(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            tls: None,
        };

        // Mapped address returns the external address.
        assert_eq!(conn.remap_addr("10.0.0.1:7000"), "ext1.example.com:17000");
        assert_eq!(conn.remap_addr("10.0.0.2:7001"), "ext2.example.com:17001");
        // Unmapped address is returned as-is.
        assert_eq!(conn.remap_addr("10.0.0.3:7002"), "10.0.0.3:7002");
    }

    #[test]
    fn remap_addr_address_map_takes_priority_over_host_override() {
        let mut map = HashMap::new();
        map.insert(
            "10.0.0.1:7000".to_string(),
            "ext1.example.com:17000".to_string(),
        );

        let conn = ClusterConnection {
            nodes: HashMap::new(),
            topology: make_topology(),
            default_node: String::new(),
            seed_addr: String::new(),
            replica_backoff: HashMap::new(),
            last_master_repair: None,
            replica_refresh: None,
            host_override: Some("127.0.0.1".to_string()),
            address_map: Some(map),
            read_preference: ReadPreference::Master,
            read_routing: Arc::new(RoundRobinRouting::new()),
            max_redirects: MAX_REDIRECTS,
            credentials: None,
            connection_config: ConnectionConfig::default(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            tls: None,
        };

        // Address in the map uses the map (takes priority).
        assert_eq!(conn.remap_addr("10.0.0.1:7000"), "ext1.example.com:17000");
        // Address not in the map falls back to host_override.
        assert_eq!(conn.remap_addr("10.0.0.2:7001"), "127.0.0.1:7001");
    }

    #[test]
    fn remap_topology_with_map_changes_matched_addresses() {
        let mut topo = make_topology();
        let mut map = HashMap::new();
        map.insert(
            "10.0.0.1:7000".to_string(),
            "ext1.example.com:17000".to_string(),
        );
        map.insert(
            "10.0.0.4:7003".to_string(),
            "ext4.example.com:17003".to_string(),
        );

        remap_topology_with_map(&mut topo, &map);

        // Matched master is remapped.
        assert_eq!(topo.slot_ranges()[0].master.host, "ext1.example.com");
        assert_eq!(topo.slot_ranges()[0].master.port, 17000);
        // Matched replica is remapped.
        assert_eq!(topo.slot_ranges()[0].replicas[0].host, "ext4.example.com");
        assert_eq!(topo.slot_ranges()[0].replicas[0].port, 17003);
        // Unmatched addresses are unchanged.
        assert_eq!(topo.slot_ranges()[1].master.host, "10.0.0.2");
        assert_eq!(topo.slot_ranges()[1].master.port, 7001);
    }

    // -- route_command tests --

    #[test]
    fn route_to_correct_master() {
        // Verify topology lookup routes to the right master based on slot.
        let topo = ClusterTopology::new(vec![
            SlotRange {
                start: 0,
                end: 5460,
                master: NodeAddr {
                    host: "127.0.0.1".to_string(),
                    port: 7000,
                },
                replicas: vec![],
            },
            SlotRange {
                start: 5461,
                end: 16383,
                master: NodeAddr {
                    host: "127.0.0.1".to_string(),
                    port: 7001,
                },
                replicas: vec![],
            },
        ]);

        // We need real entries in the map for routing to match.
        // Use a trick: insert with empty connections isn't possible,
        // but we can verify the routing logic by checking the addr_string.
        // For a proper unit test, let's just verify the topology lookup:
        let slot = slot_for_key(b"foo"); // 12182
        let master = topo.master_for_slot(slot).unwrap();
        assert_eq!(master.port, 7001); // slot 12182 > 5460

        let slot2 = slot_for_key(b"hello"); // 866
        let master2 = topo.master_for_slot(slot2).unwrap();
        assert_eq!(master2.port, 7000); // slot 866 < 5460
    }

    // -- update_slot_owner tests --

    #[test]
    fn update_slot_owner_changes_master() {
        let mut conn = ClusterConnection {
            nodes: HashMap::new(),
            topology: make_topology(),
            default_node: "10.0.0.1:7000".to_string(),
            seed_addr: String::new(),
            replica_backoff: HashMap::new(),
            last_master_repair: None,
            replica_refresh: None,
            host_override: None,
            address_map: None,
            read_preference: ReadPreference::Master,
            read_routing: Arc::new(RoundRobinRouting::new()),
            max_redirects: MAX_REDIRECTS,
            credentials: None,
            connection_config: ConnectionConfig::default(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            tls: None,
        };

        // Slot 100 is in range 0-5460, owned by 10.0.0.1:7000.
        assert_eq!(conn.topology.master_for_slot(100).unwrap().port, 7000);

        // Simulate a MOVED redirect.
        conn.update_slot_owner(100, "10.0.0.9:9000");
        assert_eq!(conn.topology.master_for_slot(100).unwrap().host, "10.0.0.9");
        assert_eq!(conn.topology.master_for_slot(100).unwrap().port, 9000);
    }

    #[test]
    fn update_slot_owner_moves_only_the_named_slot() {
        let mut conn = ClusterConnection {
            nodes: HashMap::new(),
            topology: make_topology(),
            default_node: "10.0.0.1:7000".to_string(),
            seed_addr: String::new(),
            replica_backoff: HashMap::new(),
            last_master_repair: None,
            replica_refresh: None,
            host_override: None,
            address_map: None,
            read_preference: ReadPreference::Master,
            read_routing: Arc::new(RoundRobinRouting::new()),
            max_redirects: MAX_REDIRECTS,
            credentials: None,
            connection_config: ConnectionConfig::default(),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            tls: None,
        };

        // A single-slot MOVED must not steal the rest of the 0-5460 range --
        // that was the redirect ping-pong bug during live resharding.
        conn.update_slot_owner(100, "10.0.0.9:9000");
        assert_eq!(conn.topology.master_for_slot(100).unwrap().port, 9000);
        assert_eq!(conn.topology.master_for_slot(99).unwrap().port, 7000);
        assert_eq!(conn.topology.master_for_slot(101).unwrap().port, 7000);
        assert_eq!(conn.topology.master_for_slot(0).unwrap().port, 7000);
        assert_eq!(conn.topology.master_for_slot(5460).unwrap().port, 7000);
    }

    #[test]
    fn builder_defaults_max_redirects() {
        let builder = ClusterConnection::builder("127.0.0.1:7000");
        assert_eq!(builder.max_redirects, MAX_REDIRECTS);
    }

    #[test]
    fn builder_sets_max_redirects() {
        let builder = ClusterConnection::builder("127.0.0.1:7000").max_redirects(10);
        assert_eq!(builder.max_redirects, 10);
    }

    #[test]
    fn builder_defaults_resp_limits() {
        let builder = ClusterConnection::builder("127.0.0.1:7000");
        assert_eq!(
            builder.connection_config.resp_limits(),
            RespLimits::default()
        );
        assert_eq!(builder.connection_config.protocol(), ProtocolVersion::Auto);
    }

    #[test]
    fn builder_sets_resp_limits() {
        let limits = RespLimits {
            max_frame_size: 1024,
            max_depth: 8,
        };
        let builder = ClusterConnection::builder("127.0.0.1:7000").resp_limits(limits);
        assert_eq!(builder.connection_config.resp_limits(), limits);
    }

    #[test]
    fn builder_retains_full_connection_config_and_composable_overrides() {
        let limits = RespLimits {
            max_frame_size: 2048,
            max_depth: 7,
        };
        let config = ConnectionConfig::new()
            .with_connect_timeout(Some(std::time::Duration::from_secs(3)))
            .with_protocol(ProtocolVersion::Resp2)
            .with_resp_limits(limits);

        let builder = ClusterConnection::builder("127.0.0.1:7000")
            .connection_config(config)
            .protocol(ProtocolVersion::Resp3);

        assert_eq!(
            builder.connection_config.connect_timeout(),
            Some(std::time::Duration::from_secs(3))
        );
        assert_eq!(builder.connection_config.protocol(), ProtocolVersion::Resp3);
        assert_eq!(builder.connection_config.resp_limits(), limits);
    }

    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    #[test]
    fn tls_server_names_strip_only_ipv6_brackets() {
        assert_eq!(tls_server_name("[::1]:6379"), "::1");
        assert_eq!(tls_server_name("2001:db8::42:6379"), "2001:db8::42");
        assert_eq!(
            tls_server_name("redis.example.com:6379"),
            "redis.example.com"
        );
        assert_eq!(tls_server_name("127.0.0.1:6379"), "127.0.0.1");
    }

    #[cfg(feature = "tls-rustls")]
    #[tokio::test]
    async fn tls_connector_accepts_a_bracketed_ipv6_socket_address() {
        let listener = match tokio::net::TcpListener::bind("[::1]:0").await {
            Ok(listener) => listener,
            Err(error) if error.kind() == std::io::ErrorKind::AddrNotAvailable => {
                eprintln!("skipping TLS IPv6 connector test: IPv6 loopback is unavailable");
                return;
            }
            Err(error) => panic!("bind IPv6 loopback: {error}"),
        };
        let address = listener.local_addr().expect("read listener address");
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept TLS client");
            stream.writable().await.expect("wait for writable socket");
            stream
                .try_write(b"not a TLS record")
                .expect("write invalid TLS response");
        });
        let connector = ClusterNodeConnector::new(
            ConnectionConfig::default(),
            None,
            Some(Arc::new(redis_tower_core::tls::TlsConfig::default_rustls())),
        );

        let error = match connector.connect(&address.to_string(), false).await {
            Ok(_) => panic!("invalid test server cannot finish TLS"),
            Err(error) => error,
        };
        server.await.expect("join test TLS server");

        match &error {
            RedisError::Connection { source, .. } => assert_ne!(
                source.kind(),
                std::io::ErrorKind::InvalidInput,
                "rustls rejected the bracketed IPv6 server name: {error}"
            ),
            other => panic!("expected TLS connection error, got {other}"),
        }
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn node_setup_authenticates_before_hello_and_configures_replica_last() {
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let connector = ClusterNodeConnector::new(
            ConnectionConfig::new()
                .with_protocol(ProtocolVersion::Resp3)
                .with_client_name("cluster-logical-name"),
            Some(Arc::new(StaticCredentials::new("alice", "secret"))),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            None,
        );

        let server_task = tokio::spawn(async move {
            let mut framed = Framed::new(RedisStream::Unix(server), RespCodec::new());
            for expected in [b"AUTH".as_slice(), b"HELLO", b"CLIENT", b"READONLY"] {
                let frame = framed.next().await.unwrap().unwrap();
                assert_eq!(command_name(&frame), expected);
                if expected == b"CLIENT" {
                    assert_eq!(
                        frame,
                        array(vec![
                            bulk("CLIENT"),
                            bulk("SETNAME"),
                            bulk("cluster-logical-name")
                        ])
                    );
                }
                framed
                    .send(Frame::SimpleString(b"OK"[..].into()))
                    .await
                    .unwrap();
            }
        });

        let conn = RedisConnection::from_stream(RedisStream::Unix(client));
        let conn = connector.finish_setup(conn, true).await.unwrap();
        assert!(conn.is_resp3());
        server_task.await.unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn failed_auth_stops_before_protocol_negotiation() {
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let connector = ClusterNodeConnector::new(
            ConnectionConfig::new().with_protocol(ProtocolVersion::Resp3),
            Some(Arc::new(StaticCredentials::password("wrong"))),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            None,
        );

        let server_task = tokio::spawn(async move {
            let mut framed = Framed::new(RedisStream::Unix(server), RespCodec::new());
            for _ in 0..2 {
                let frame = framed.next().await.unwrap().unwrap();
                assert_eq!(command_name(&frame), b"AUTH");
                framed
                    .send(Frame::Error(b"WRONGPASS invalid credentials"[..].into()))
                    .await
                    .unwrap();
            }
            assert!(
                framed.next().await.is_none(),
                "HELLO must not be sent after initial and refreshed AUTH fail"
            );
        });

        let conn = RedisConnection::from_stream(RedisStream::Unix(client));
        let error = match connector.finish_setup(conn, false).await {
            Ok(_) => panic!("authentication unexpectedly succeeded"),
            Err(error) => error,
        };
        assert!(matches!(error, RedisError::Redis(message) if message.contains("WRONGPASS")));
        server_task.await.unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn node_setup_force_refreshes_once_before_resp3_negotiation() {
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let refreshes = Arc::new(AtomicUsize::new(0));
        let connector = ClusterNodeConnector::new(
            ConnectionConfig::new().with_protocol(ProtocolVersion::Resp3),
            Some(Arc::new(RefreshingProvider {
                refreshes: Arc::clone(&refreshes),
            })),
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            None,
        );

        let server_task = tokio::spawn(async move {
            let mut framed = Framed::new(RedisStream::Unix(server), RespCodec::new());
            let stale = framed.next().await.unwrap().unwrap();
            assert_eq!(command_name(&stale), b"AUTH");
            framed
                .send(Frame::Error(b"WRONGPASS stale"[..].into()))
                .await
                .unwrap();
            let fresh = framed.next().await.unwrap().unwrap();
            assert_eq!(command_name(&fresh), b"AUTH");
            framed
                .send(Frame::SimpleString(b"OK"[..].into()))
                .await
                .unwrap();
            let hello = framed.next().await.unwrap().unwrap();
            assert_eq!(command_name(&hello), b"HELLO");
            framed
                .send(Frame::Map(vec![(bulk("proto"), Frame::Integer(3))]))
                .await
                .unwrap();
        });

        let conn = RedisConnection::from_stream(RedisStream::Unix(client));
        let conn = connector.finish_setup(conn, false).await.unwrap();
        assert!(conn.is_resp3());
        assert_eq!(refreshes.load(Ordering::SeqCst), 1);
        server_task.await.unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn pushed_credentials_reach_all_nodes_and_discard_rejections() {
        let (accepted_client, accepted_server) = tokio::net::UnixStream::pair().unwrap();
        let (rejected_client, rejected_server) = tokio::net::UnixStream::pair().unwrap();
        let mut cluster = ClusterConnection::empty_for_test();
        cluster.nodes.insert(
            "127.0.0.1:7000".to_string(),
            NodeSocket::master(RedisConnection::from_stream(RedisStream::Unix(
                accepted_client,
            ))),
        );
        cluster.nodes.insert(
            "127.0.0.1:7001".to_string(),
            NodeSocket::master(RedisConnection::from_stream(RedisStream::Unix(
                rejected_client,
            ))),
        );

        let accepted = tokio::spawn(async move {
            let mut framed = Framed::new(RedisStream::Unix(accepted_server), RespCodec::new());
            let auth = framed.next().await.unwrap().unwrap();
            assert_eq!(command_name(&auth), b"AUTH");
            framed
                .send(Frame::SimpleString(b"OK"[..].into()))
                .await
                .unwrap();
        });
        let rejected = tokio::spawn(async move {
            let mut framed = Framed::new(RedisStream::Unix(rejected_server), RespCodec::new());
            let auth = framed.next().await.unwrap().unwrap();
            assert_eq!(command_name(&auth), b"AUTH");
            framed
                .send(Frame::Error(b"WRONGPASS rejected"[..].into()))
                .await
                .unwrap();
        });

        let error = cluster
            .reauthenticate_all(&Credentials::new("alice", "fresh"))
            .await
            .unwrap_err();
        assert!(matches!(error, RedisError::Redis(message) if message.contains("WRONGPASS")));
        accepted.await.unwrap();
        rejected.await.unwrap();
        assert!(cluster.nodes.contains_key("127.0.0.1:7000"));
        assert!(!cluster.nodes.contains_key("127.0.0.1:7001"));
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn forced_resp3_surfaces_hello_rejection() {
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let connector = ClusterNodeConnector::new(
            ConnectionConfig::new().with_protocol(ProtocolVersion::Resp3),
            None,
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            None,
        );

        let server_task = tokio::spawn(async move {
            let mut framed = Framed::new(RedisStream::Unix(server), RespCodec::new());
            let frame = framed.next().await.unwrap().unwrap();
            assert_eq!(command_name(&frame), b"HELLO");
            framed
                .send(Frame::Error(b"ERR unknown command 'HELLO'"[..].into()))
                .await
                .unwrap();
        });

        let conn = RedisConnection::from_stream(RedisStream::Unix(client));
        let error = match connector.finish_setup(conn, false).await {
            Ok(_) => panic!("forced RESP3 unexpectedly succeeded"),
            Err(error) => error,
        };
        assert!(matches!(error, RedisError::Redis(message) if message.contains("unknown command")));
        server_task.await.unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn explicit_resp2_does_not_send_hello_on_fresh_connection() {
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let connector = ClusterNodeConnector::new(
            ConnectionConfig::new().with_protocol(ProtocolVersion::Resp2),
            None,
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            None,
        );

        let conn = RedisConnection::from_stream(RedisStream::Unix(client));
        let conn = connector.finish_setup(conn, false).await.unwrap();
        assert!(!conn.is_resp3());

        let mut framed = Framed::new(RedisStream::Unix(server), RespCodec::new());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), framed.next())
                .await
                .is_err(),
            "fresh RESP2 setup unexpectedly wrote HELLO"
        );
        drop(conn);
    }

    // -- connect_url parsing --

    #[tokio::test]
    async fn parse_cluster_url_acl_user_and_tls() {
        let (seed, creds, tls) =
            parse_cluster_url("rediss://alice:s3cret@cluster.example.com:7000").unwrap();
        assert_eq!(seed, "cluster.example.com:7000");
        assert!(tls);
        let creds = creds.unwrap().get_credentials().await.unwrap();
        assert_eq!(creds.username.as_deref(), Some("alice"));
        assert_eq!(creds.password, "s3cret");
    }

    #[tokio::test]
    async fn parse_cluster_url_password_only_is_legacy_auth() {
        // redis://:pass@ -- the `requirepass` case: AUTH with no username.
        let (seed, creds, tls) = parse_cluster_url("redis://:hunter2@127.0.0.1:6379").unwrap();
        assert_eq!(seed, "127.0.0.1:6379");
        assert!(!tls);
        let creds = creds.unwrap().get_credentials().await.unwrap();
        assert_eq!(creds.username, None);
        assert_eq!(creds.password, "hunter2");
    }

    #[test]
    fn parse_cluster_url_no_auth() {
        let (seed, creds, tls) = parse_cluster_url("redis://127.0.0.1:6379").unwrap();
        assert_eq!(seed, "127.0.0.1:6379");
        assert!(creds.is_none());
        assert!(!tls);
    }

    #[tokio::test]
    async fn parse_cluster_url_percent_decodes_credentials() {
        // Managed-service passwords routinely contain URL-special characters;
        // they arrive percent-encoded and must be decoded before AUTH.
        let (seed, creds, _tls) =
            parse_cluster_url("redis://alice:p%40ss%3Aw0rd@127.0.0.1:7000").unwrap();
        assert_eq!(seed, "127.0.0.1:7000");
        let creds = creds.unwrap().get_credentials().await.unwrap();
        assert_eq!(creds.username.as_deref(), Some("alice"));
        assert_eq!(creds.password, "p@ss:w0rd");
    }

    #[test]
    fn parse_cluster_url_rejects_unix_socket() {
        assert!(parse_cluster_url("unix:///tmp/redis.sock").is_err());
    }

    // -- redirect edge cases --

    #[test]
    fn parse_moved_with_ipv6() {
        let frame = Frame::Error(Bytes::from("MOVED 3999 ::1:7001"));
        match parse_redirect(&frame).map(|redirect| redirect.resolved_against("127.0.0.1:7000")) {
            Some(Redirect::Moved { slot, addr }) => {
                assert_eq!(slot, 3999);
                assert_eq!(addr, "::1:7001");
            }
            _ => panic!("should parse as Moved"),
        }
    }

    #[test]
    fn only_a_bare_port_inherits_the_replying_host() {
        assert_eq!(resolve_redirect_addr(":6381", "[::1]:7000"), "[::1]:6381");
        for target in ["::1:7001", "::ffff:127.0.0.1:7001", "[::1]:7001"] {
            assert_eq!(resolve_redirect_addr(target, "127.0.0.1:7000"), target);
        }
    }

    #[test]
    fn parse_moved_invalid_slot() {
        let frame = Frame::Error(Bytes::from("MOVED notanumber 127.0.0.1:7001"));
        assert!(parse_redirect(&frame).is_none());
    }

    #[test]
    fn parse_ask_invalid_slot() {
        let frame = Frame::Error(Bytes::from("ASK notanumber 127.0.0.1:7001"));
        assert!(parse_redirect(&frame).is_none());
    }

    #[test]
    fn parse_redirect_rejects_slots_outside_the_slot_table() {
        for message in ["MOVED 16384 127.0.0.1:7001", "ASK 20000 127.0.0.1:7001"] {
            let frame = Frame::Error(Bytes::from(message));
            assert!(parse_redirect(&frame).is_none(), "{message}");
        }
        let frame = Frame::Error(Bytes::from("MOVED 16383 127.0.0.1:7001"));
        assert!(matches!(
            parse_redirect(&frame),
            Some(Redirect::Moved { slot: 16_383, .. })
        ));
    }

    #[test]
    fn parse_redirect_too_few_parts() {
        let frame = Frame::Error(Bytes::from("MOVED"));
        assert!(parse_redirect(&frame).is_none());
    }

    // -- ReadRoutingStrategy tests --
    //
    // Coverage for ReadPreference and the built-in strategies (RoundRobin,
    // Random, FirstReplica) lives in `redis_tower::read_routing`, where
    // those types are now defined. What's left here is cluster-specific:
    // the builder wiring and a custom strategy implementation.

    fn make_replicas() -> Vec<NodeAddr> {
        vec![
            NodeAddr {
                host: "10.0.0.1".to_string(),
                port: 7001,
            },
            NodeAddr {
                host: "10.0.0.2".to_string(),
                port: 7002,
            },
            NodeAddr {
                host: "10.0.0.3".to_string(),
                port: 7003,
            },
        ]
    }

    #[test]
    fn builder_accepts_custom_strategy() {
        // Verify the builder compiles and stores a custom strategy.
        let builder = ClusterConnection::builder("127.0.0.1:7000")
            .read_preference(ReadPreference::PreferReplica)
            .read_routing(FirstReplicaRouting);

        assert!(builder.read_routing.is_some());
        assert_eq!(builder.read_preference, ReadPreference::PreferReplica);
    }

    #[test]
    fn builder_defaults_to_no_custom_strategy() {
        let builder = ClusterConnection::builder("127.0.0.1:7000");

        assert!(builder.read_routing.is_none());
        assert_eq!(builder.read_preference, ReadPreference::Master);
    }

    /// A custom strategy for testing that always returns the last replica.
    struct LastReplicaRouting;

    impl ReadRoutingStrategy for LastReplicaRouting {
        fn select_replica<'a>(&self, _slot: u16, replicas: &'a [NodeAddr]) -> Option<&'a NodeAddr> {
            replicas.last()
        }
    }

    #[test]
    fn custom_strategy_is_usable() {
        let strategy = LastReplicaRouting;
        let replicas = make_replicas();

        let selected = strategy.select_replica(0, &replicas).unwrap();
        assert_eq!(selected.port, 7003);
    }
}
