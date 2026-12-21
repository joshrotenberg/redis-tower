//! Sentinel discovery for the current master and its replicas.
//!
//! The free functions in this module are useful when an application needs to
//! inspect Sentinel directly. Most applications should use
//! [`crate::SentinelConnection`], [`crate::SentinelClient`], or
//! [`crate::MultiplexedSentinelClient`], which combine discovery with command
//! execution and failover recovery.
//!
//! # Example
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use redis_tower_sentinel::discovery::discover_master;
//!
//! let sentinels = vec![
//!     "127.0.0.1:26379".to_owned(),
//!     "127.0.0.1:26380".to_owned(),
//! ];
//! let master = discover_master(&sentinels, "mymaster").await?;
//! println!("current master: {master}");
//! # Ok(())
//! # }
//! ```

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use redis_tower::NodeAddr;
use redis_tower::credentials::{CredentialProvider, authenticate_with_refresh};
use redis_tower_core::{ConnectionConfig, Frame, ProtocolVersion, RedisConnection, RedisError};
use redis_tower_protocol::RespLimits;
use redis_tower_protocol::helpers::{array, bulk};

/// Configuration for sentinel and node connections.
///
/// Holds independent credentials and (when a TLS feature is enabled) TLS
/// configs for the two hops a sentinel client makes, plus RESP decode limits
/// shared by every connection:
///
/// - **Sentinel hop** -- connects to the sentinel nodes for discovery.
/// - **Node hop** -- connects to the discovered master.
///
/// Sentinels and the master commonly use different passwords in production, so
/// credentials and TLS are configured independently. RESP limits apply to both
/// hops, including connections created during failover. Use
/// [`SentinelConnectionBuilder`], [`SentinelClientBuilder`], or
/// [`MultiplexedSentinelClientBuilder`] instead of constructing this directly.
///
/// [`SentinelConnectionBuilder`]: crate::connection::SentinelConnectionBuilder
/// [`SentinelClientBuilder`]: crate::client::SentinelClientBuilder
/// [`MultiplexedSentinelClientBuilder`]: crate::multiplexed::MultiplexedSentinelClientBuilder
#[derive(Clone, Default)]
pub struct SentinelConfig {
    /// Credentials for authenticating to sentinel nodes.
    pub(crate) sentinel_credentials: Option<Arc<dyn CredentialProvider>>,
    /// Credentials for authenticating to the Redis data node (master).
    pub(crate) node_credentials: Option<Arc<dyn CredentialProvider>>,
    /// Combined connection setup and ROLE budget per candidate master.
    pub(crate) node_check_timeout: Option<Duration>,
    /// RESP decode limits applied to every sentinel and data-node connection.
    pub(crate) resp_limits: RespLimits,
    /// TLS configuration for sentinel connections.
    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    pub(crate) sentinel_tls: Option<Arc<redis_tower_core::tls::TlsConfig>>,
    /// TLS configuration for node (master) connections.
    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    pub(crate) node_tls: Option<Arc<redis_tower_core::tls::TlsConfig>>,
}

/// Open a connection to `addr`, optionally using TLS and/or authenticating.
///
/// When a TLS feature is enabled and `tls` is `Some`, the connection is
/// upgraded via `RedisConnection::connect_tls_with_config`. Otherwise a plain
/// TCP connection is made. The configured RESP limits apply before any
/// connection setup response is decoded. The transport starts in RESP2;
/// optional `AUTH` completes before automatic RESP3 negotiation so a protected
/// server cannot make `HELLO` silently fall back to RESP2.
pub(crate) async fn connect_hop(
    addr: &str,
    credentials: Option<&Arc<dyn CredentialProvider>>,
    resp_limits: RespLimits,
    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))] tls: Option<
        &Arc<redis_tower_core::tls::TlsConfig>,
    >,
) -> Result<RedisConnection, RedisError> {
    let connection_config = ConnectionConfig::new()
        .with_resp_limits(resp_limits)
        .with_protocol(ProtocolVersion::Resp2);
    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    let conn = match tls {
        Some(tls_cfg) => {
            let hostname = tls_server_name(addr);
            RedisConnection::connect_tls_with_config(addr, hostname, tls_cfg, &connection_config)
                .await?
        }
        None => RedisConnection::connect_with_config(addr, &connection_config).await?,
    };
    #[cfg(not(any(feature = "tls-rustls", feature = "tls-native-tls")))]
    let conn = RedisConnection::connect_with_config(addr, &connection_config).await?;

    finish_hop_setup(conn, credentials).await
}

/// The TLS server name for a `host:port` address. IPv6 literals arrive
/// bracketed (`[::1]:26379`), and TLS libraries reject the brackets.
#[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
fn tls_server_name(addr: &str) -> &str {
    let host = addr.rsplit_once(':').map(|(host, _)| host).unwrap_or(addr);
    host.strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host)
}

async fn finish_hop_setup(
    mut conn: RedisConnection,
    credentials: Option<&Arc<dyn CredentialProvider>>,
) -> Result<RedisConnection, RedisError> {
    if let Some(provider) = credentials {
        authenticate_with_refresh(&mut conn, provider.as_ref()).await?;
    }
    conn.negotiate_protocol(ProtocolVersion::Auto).await?;
    Ok(conn)
}

/// Discover the current master address by querying sentinel nodes.
///
/// Tries each sentinel in order until one responds. Returns the
/// master's `"host:port"` address.
///
/// Uses a default per-sentinel timeout of 1 second so that an
/// unreachable sentinel fails fast rather than blocking on the OS TCP
/// connect timeout. See [`discover_master_with_timeout`] to customize.
///
/// Sentinel connections are made without credentials or TLS. For auth/TLS,
/// use [`SentinelConnection::builder`](crate::connection::SentinelConnection::builder).
pub async fn discover_master(
    sentinel_addrs: &[String],
    master_name: &str,
) -> Result<String, RedisError> {
    discover_master_with_config(sentinel_addrs, master_name, &SentinelConfig::default()).await
}

/// Discover the current master address, with a per-sentinel timeout.
///
/// Like [`discover_master`], but each sentinel query is bounded by
/// `timeout`. A sentinel that does not respond within the timeout is
/// skipped and the next sentinel is tried. This prevents an unreachable
/// sentinel from blocking discovery on the OS TCP connect timeout.
///
/// Sentinel connections are made without credentials or TLS. For auth/TLS,
/// use [`SentinelConnection::builder`](crate::connection::SentinelConnection::builder).
pub async fn discover_master_with_timeout(
    sentinel_addrs: &[String],
    master_name: &str,
    timeout: Duration,
) -> Result<String, RedisError> {
    discover_master_with_config_timeout(
        sentinel_addrs,
        master_name,
        &SentinelConfig::default(),
        timeout,
    )
    .await
}

/// Discover the current master address using the given sentinel config.
///
/// Uses the config's sentinel credentials and TLS for sentinel connections.
/// Uses a default per-sentinel timeout of 1 second.
pub(crate) async fn discover_master_with_config(
    sentinel_addrs: &[String],
    master_name: &str,
    config: &SentinelConfig,
) -> Result<String, RedisError> {
    discover_master_with_config_timeout(
        sentinel_addrs,
        master_name,
        config,
        Duration::from_millis(1000),
    )
    .await
}

/// Discover the current master address using the given sentinel config and timeout.
pub(crate) async fn discover_master_with_config_timeout(
    sentinel_addrs: &[String],
    master_name: &str,
    config: &SentinelConfig,
    timeout: Duration,
) -> Result<String, RedisError> {
    for addr in sentinel_addrs {
        match tokio::time::timeout(timeout, query_master_addr(addr, master_name, config)).await {
            Ok(Ok(master_addr)) => return Ok(master_addr),
            Ok(Err(e)) => {
                tracing::warn!(
                    sentinel_addr = %addr,
                    master_name = %master_name,
                    error = %e,
                    "sentinel: failed to query sentinel"
                );
                continue;
            }
            Err(_timeout) => {
                tracing::warn!(
                    sentinel_addr = %addr,
                    master_name = %master_name,
                    "sentinel: timed out querying sentinel"
                );
                continue;
            }
        }
    }
    Err(RedisError::Redis(format!(
        "no sentinel responded for master '{master_name}'"
    )))
}

/// Discover replica addresses from a sentinel.
///
/// Sentinel connections are made without credentials or TLS. For auth/TLS,
/// use [`SentinelConnection::builder`](crate::connection::SentinelConnection::builder).
pub async fn discover_replicas(
    sentinel_addrs: &[String],
    master_name: &str,
) -> Result<Vec<String>, RedisError> {
    discover_replicas_with_config(sentinel_addrs, master_name, &SentinelConfig::default()).await
}

/// Discover replica addresses using the given sentinel config.
pub(crate) async fn discover_replicas_with_config(
    sentinel_addrs: &[String],
    master_name: &str,
    config: &SentinelConfig,
) -> Result<Vec<String>, RedisError> {
    for addr in sentinel_addrs {
        match query_replicas(addr, master_name, config).await {
            Ok(replicas) => return Ok(replicas),
            Err(_) => continue,
        }
    }
    Err(RedisError::Redis(format!(
        "no sentinel responded for replicas of '{master_name}'"
    )))
}

/// Discover replicas via sentinel and connect to each one.
///
/// Best-effort on both axes: a sentinel discovery failure is treated the
/// same as an empty replica list, and a replica that refuses the connection
/// is logged and skipped rather than failing the whole call. Callers apply
/// their configured read preference when this returns an empty result.
///
/// Uses `config.node_credentials` and `config.node_tls`, matching the master
/// (node) hop, since sentinel-monitored replicas commonly share the master's
/// data-plane credentials.
pub(crate) async fn connect_replicas(
    sentinel_addrs: &[String],
    master_name: &str,
    config: &SentinelConfig,
) -> (HashMap<String, RedisConnection>, Vec<NodeAddr>) {
    let addrs = match discover_replicas_with_config(sentinel_addrs, master_name, config).await {
        Ok(addrs) => addrs,
        Err(error) => {
            tracing::warn!(
                master_name,
                error = %error,
                "sentinel: replica discovery failed, no replica is available"
            );
            return (HashMap::new(), Vec::new());
        }
    };

    let mut connections = HashMap::new();
    let mut resolved = Vec::new();
    for addr in addrs {
        let Some(node) = NodeAddr::parse(&addr) else {
            tracing::warn!(addr, "sentinel: replica address is not host:port, skipping");
            continue;
        };
        match connect_hop(
            &addr,
            config.node_credentials.as_ref(),
            config.resp_limits,
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            config.node_tls.as_ref(),
        )
        .await
        {
            Ok(conn) => {
                if connections.insert(node.addr_string(), conn).is_none() {
                    resolved.push(node);
                }
            }
            Err(error) => {
                tracing::warn!(
                    addr,
                    error = %error,
                    "sentinel: failed to connect to replica, skipping"
                );
            }
        }
    }
    (connections, resolved)
}

/// Query a single sentinel for the master address.
///
/// Sends `SENTINEL GET-MASTER-ADDR-BY-NAME <name>` and parses the
/// response (a two-element array: \[host, port\]).
async fn query_master_addr(
    sentinel_addr: &str,
    master_name: &str,
    config: &SentinelConfig,
) -> Result<String, RedisError> {
    let mut conn = connect_hop(
        sentinel_addr,
        config.sentinel_credentials.as_ref(),
        config.resp_limits,
        #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
        config.sentinel_tls.as_ref(),
    )
    .await?;
    let frame = array(vec![
        bulk("SENTINEL"),
        bulk("GET-MASTER-ADDR-BY-NAME"),
        bulk(master_name),
    ]);
    let responses = conn.execute_pipeline(vec![frame]).await?;
    let response = responses
        .into_iter()
        .next()
        .ok_or(RedisError::ConnectionClosed)?;

    parse_addr_response(&response)
}

/// Query a sentinel for replica addresses.
///
/// Sends `SENTINEL REPLICAS <name>` (Redis 7+) and parses the response.
async fn query_replicas(
    sentinel_addr: &str,
    master_name: &str,
    config: &SentinelConfig,
) -> Result<Vec<String>, RedisError> {
    let mut conn = connect_hop(
        sentinel_addr,
        config.sentinel_credentials.as_ref(),
        config.resp_limits,
        #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
        config.sentinel_tls.as_ref(),
    )
    .await?;

    // Try SENTINEL REPLICAS first (Redis 7+), fall back to SENTINEL SLAVES.
    let frame = array(vec![bulk("SENTINEL"), bulk("REPLICAS"), bulk(master_name)]);
    let responses = conn.execute_pipeline(vec![frame]).await?;
    let response = responses
        .into_iter()
        .next()
        .ok_or(RedisError::ConnectionClosed)?;

    // If REPLICAS fails (older Redis), try SLAVES.
    if let Frame::Error(_) = &response {
        let mut conn2 = connect_hop(
            sentinel_addr,
            config.sentinel_credentials.as_ref(),
            config.resp_limits,
            #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
            config.sentinel_tls.as_ref(),
        )
        .await?;
        let frame = array(vec![bulk("SENTINEL"), bulk("SLAVES"), bulk(master_name)]);
        let responses = conn2.execute_pipeline(vec![frame]).await?;
        let response = responses
            .into_iter()
            .next()
            .ok_or(RedisError::ConnectionClosed)?;
        return parse_replicas_response(&response);
    }

    parse_replicas_response(&response)
}

/// Parse the response from SENTINEL GET-MASTER-ADDR-BY-NAME.
///
/// Returns `"host:port"`.
fn parse_addr_response(frame: &Frame) -> Result<String, RedisError> {
    match frame {
        Frame::Array(Some(items)) if items.len() == 2 => {
            let host = extract_bulk_string(&items[0])?;
            let port = extract_bulk_string(&items[1])?;
            Ok(format!("{host}:{port}"))
        }
        Frame::Null | Frame::Array(None) => Err(RedisError::Redis(
            "master not found by sentinel".to_string(),
        )),
        other => Err(RedisError::UnexpectedResponse {
            expected: "two-element array [host, port]",
            actual: format!("{other:?}"),
        }),
    }
}

/// Parse the response from SENTINEL REPLICAS/SLAVES.
///
/// Returns a list of `"host:port"` addresses.
fn parse_replicas_response(frame: &Frame) -> Result<Vec<String>, RedisError> {
    let items = match frame {
        Frame::Array(Some(items)) => items,
        Frame::Array(None) => return Ok(Vec::new()),
        other => {
            return Err(RedisError::UnexpectedResponse {
                expected: "array of replica info",
                actual: format!("{other:?}"),
            });
        }
    };

    let mut addrs = Vec::new();
    for item in items {
        // Each replica is a flat array of alternating key-value pairs.
        if let Ok(map) = parse_flat_map(item)
            && let (Some(ip), Some(port)) = (map.get("ip"), map.get("port"))
        {
            addrs.push(format!("{ip}:{port}"));
        }
    }
    Ok(addrs)
}

/// Parse a key-value reply into a map, accepting both the RESP2 flat
/// key-value array and the RESP3 map shape.
fn parse_flat_map(frame: &Frame) -> Result<std::collections::HashMap<String, String>, RedisError> {
    let mut map = std::collections::HashMap::new();
    match frame {
        Frame::Array(Some(items)) => {
            let mut i = 0;
            while i + 1 < items.len() {
                let key = extract_bulk_string(&items[i])?;
                let value = extract_bulk_string(&items[i + 1])?;
                map.insert(key, value);
                i += 2;
            }
        }
        // RESP3 returns the per-replica info as a map rather than a flat array.
        Frame::Map(pairs) => {
            for (k, v) in pairs {
                map.insert(extract_bulk_string(k)?, extract_bulk_string(v)?);
            }
        }
        other => {
            return Err(RedisError::UnexpectedResponse {
                expected: "flat key-value array or map",
                actual: format!("{other:?}"),
            });
        }
    }
    Ok(map)
}

fn extract_bulk_string(frame: &Frame) -> Result<String, RedisError> {
    match frame {
        Frame::BulkString(Some(b)) => Ok(String::from_utf8_lossy(b).into_owned()),
        other => Err(RedisError::UnexpectedResponse {
            expected: "bulk string",
            actual: format!("{other:?}"),
        }),
    }
}

/// True if a `ROLE` reply indicates the connected node is a master.
///
/// `ROLE` returns an array whose first element is the role name -- `master`,
/// `slave`, or `sentinel`. Sentinel's view of which node is the master can lag
/// a real failover, so after (re)connecting to the address it reports, callers
/// confirm the node actually reports `master` before trusting it for writes --
/// otherwise they rebind to the demoted replica and keep getting READONLY.
pub(crate) fn role_reports_master(frame: &Frame) -> bool {
    let Frame::Array(Some(items)) = frame else {
        return false;
    };
    match items.first() {
        Some(Frame::BulkString(Some(b))) => b.eq_ignore_ascii_case(b"master"),
        Some(Frame::SimpleString(b)) => b.eq_ignore_ascii_case(b"master"),
        _ => false,
    }
}

/// What `ROLE` says about a node a sentinel named as the master.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MasterRole {
    /// The node reports the master role.
    Confirmed,
    /// The node reports another role (`slave` or `sentinel`), or an
    /// unrecognizable one: the sentinel that named it is stale or the
    /// failover is still in progress.
    Rejected(String),
    /// ROLE is disabled or denied by an ACL. Trust the sentinel for users
    /// whose connections are otherwise usable.
    Unverified(&'static str),
    /// A server or authentication failure prevents verification.
    Failed(&'static str),
}

/// Classify a `ROLE` reply for a node a sentinel named as the master.
pub(crate) fn classify_role_reply(frame: &Frame) -> MasterRole {
    if role_reports_master(frame) {
        return MasterRole::Confirmed;
    }
    match frame {
        Frame::Error(message) => {
            // Only an unavailable command warrants trusting the sentinel.
            // Avoid propagating arbitrary server text into logs.
            const UNKNOWN: &[u8] = b"ERR unknown command ";
            if message.starts_with(b"NOPERM ") {
                MasterRole::Unverified("NOPERM")
            } else if message
                .get(..UNKNOWN.len())
                .is_some_and(|s| s.eq_ignore_ascii_case(UNKNOWN))
            {
                MasterRole::Unverified("unknown command")
            } else if message.starts_with(b"NOAUTH ") {
                MasterRole::Failed("NOAUTH")
            } else if message.starts_with(b"WRONGPASS ") {
                MasterRole::Failed("WRONGPASS")
            } else {
                MasterRole::Failed("server error")
            }
        }
        Frame::Array(Some(items)) => match items.first() {
            Some(Frame::BulkString(Some(role)) | Frame::SimpleString(role)) => {
                MasterRole::Rejected(String::from_utf8_lossy(role).into_owned())
            }
            _ => MasterRole::Rejected("an unrecognized ROLE reply".to_string()),
        },
        _ => MasterRole::Rejected("an unrecognized ROLE reply".to_string()),
    }
}

/// Issue `ROLE` on `conn` and classify the node it reaches.
pub(crate) async fn check_master_role(
    conn: &mut RedisConnection,
) -> Result<MasterRole, RedisError> {
    let responses = conn
        .execute_pipeline(vec![array(vec![bulk("ROLE")])])
        .await?;
    let frame = responses
        .into_iter()
        .next()
        .ok_or(RedisError::ConnectionClosed)?;
    Ok(classify_role_reply(&frame))
}

/// Per-sentinel query budget used by verified discovery.
const SENTINEL_QUERY_TIMEOUT: Duration = Duration::from_millis(1000);

/// Budget for connecting to one reported master and checking its `ROLE`.
///
/// It covers TCP, optional TLS, authentication, protocol negotiation, and the
/// `ROLE` exchange. A node that stalls longer is skipped like a stale one, so
/// a hung former master cannot keep discovery from the next sentinel.
const NODE_CHECK_TIMEOUT: Duration = Duration::from_secs(2);

/// Ask each sentinel in turn for the master, connect to the node it names,
/// and return the first one that does not report a non-master role.
///
/// One sentinel's stale answer (a just-demoted master, or a replica) does not
/// end the pass: the node is skipped and the next sentinel is asked, so a
/// healthy sentinel later in the list still wins (redis-rs #2427). An address
/// already rejected or unreachable in this pass is not dialed again when
/// another sentinel repeats it. An ACL denial or disabled `ROLE` command
/// permits fallback to the sentinel's answer. Connecting to a reported node and
/// checking its role share a configurable budget (default [`NODE_CHECK_TIMEOUT`]). A node
/// that does not finish in time is skipped and the next sentinel is asked.
///
/// Returns the connection and the master's `"host:port"` address.
pub(crate) async fn connect_verified_master_once(
    sentinel_addrs: &[String],
    master_name: &str,
    config: &SentinelConfig,
) -> Result<(RedisConnection, String), RedisError> {
    let node_check_timeout = config.node_check_timeout.unwrap_or(NODE_CHECK_TIMEOUT);
    let mut answered = false;
    let mut tried = std::collections::HashSet::new();
    let mut last_err: Option<RedisError> = None;
    for sentinel_addr in sentinel_addrs {
        let master_addr = match tokio::time::timeout(
            SENTINEL_QUERY_TIMEOUT,
            query_master_addr(sentinel_addr, master_name, config),
        )
        .await
        {
            Ok(Ok(addr)) => addr,
            Ok(Err(error)) => {
                tracing::warn!(
                    sentinel_addr = %sentinel_addr,
                    master_name = %master_name,
                    error = %error,
                    "sentinel: failed to query sentinel"
                );
                continue;
            }
            Err(_elapsed) => {
                tracing::warn!(
                    sentinel_addr = %sentinel_addr,
                    master_name = %master_name,
                    "sentinel: timed out querying sentinel"
                );
                continue;
            }
        };
        answered = true;
        if !tried.insert(master_addr.clone()) {
            continue;
        }
        let candidate = async {
            let mut conn = connect_hop(
                &master_addr,
                config.node_credentials.as_ref(),
                config.resp_limits,
                #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
                config.node_tls.as_ref(),
            )
            .await?;
            let role = check_master_role(&mut conn).await?;
            Ok::<_, RedisError>((conn, role))
        };
        let (conn, role) = match tokio::time::timeout(node_check_timeout, candidate).await {
            Ok(Ok(checked)) => checked,
            Ok(Err(error)) => {
                tracing::warn!(
                    sentinel_addr = %sentinel_addr,
                    addr = %master_addr,
                    master_name,
                    error = %error,
                    "sentinel: failed to connect to or check the reported master"
                );
                last_err = Some(error);
                continue;
            }
            Err(_elapsed) => {
                tracing::warn!(
                    sentinel_addr = %sentinel_addr,
                    addr = %master_addr,
                    master_name,
                    timeout_ms = node_check_timeout.as_millis() as u64,
                    "sentinel: reported master did not finish setup and ROLE in time; asking the next sentinel"
                );
                last_err = Some(RedisError::Redis(format!(
                    "sentinel {sentinel_addr} returned {master_addr} for '{master_name}', but it did not answer setup and ROLE within {node_check_timeout:?}"
                )));
                continue;
            }
        };
        match role {
            MasterRole::Confirmed => return Ok((conn, master_addr)),
            MasterRole::Failed(reason) => {
                last_err = Some(RedisError::Redis(format!(
                    "ROLE failed on {master_addr} for '{master_name}' ({reason})"
                )));
            }
            MasterRole::Unverified(reason) => {
                tracing::warn!(
                    addr = %master_addr,
                    master_name,
                    reason,
                    "sentinel: ROLE refused; trusting the sentinel's master address"
                );
                return Ok((conn, master_addr));
            }
            MasterRole::Rejected(role) => {
                tracing::warn!(
                    sentinel_addr = %sentinel_addr,
                    addr = %master_addr,
                    master_name,
                    role,
                    "sentinel: reported master does not hold the master role; asking the next sentinel"
                );
                last_err = Some(RedisError::Redis(format!(
                    "sentinel {sentinel_addr} returned {master_addr} for '{master_name}', but it reports role {role}, not master"
                )));
            }
        }
    }
    if !answered {
        return Err(RedisError::Redis(format!(
            "no sentinel responded for master '{master_name}'"
        )));
    }
    Err(last_err
        .unwrap_or_else(|| RedisError::Redis("sentinel master discovery exhausted".to_string())))
}

/// Discover the master via sentinel, connect to it, and verify it actually
/// reports the master role -- retrying with exponential backoff while
/// sentinel's view lags a failover (or returns the just-demoted old master).
///
/// Returns the verified connection and the master's `"host:port"` address.
/// Sentinel connections use default config (no auth, no TLS). For auth/TLS,
/// use [`connect_verified_master_with_config`].
pub(crate) async fn connect_verified_master(
    sentinel_addrs: &[String],
    master_name: &str,
) -> Result<(RedisConnection, String), RedisError> {
    connect_verified_master_with_config(sentinel_addrs, master_name, &SentinelConfig::default())
        .await
}

/// Discover the master via sentinel and verify its role, using the given config.
///
/// Each attempt is one [`connect_verified_master_once`] pass over every
/// sentinel; attempts back off exponentially while all of them lag a
/// failover. The sentinel hop uses `config.sentinel_credentials` and
/// `config.sentinel_tls`. The node (master) hop uses `config.node_credentials`
/// and `config.node_tls`. Both hops use `config.resp_limits`.
/// Returns the verified connection and the master's `"host:port"` address.
pub(crate) async fn connect_verified_master_with_config(
    sentinel_addrs: &[String],
    master_name: &str,
    config: &SentinelConfig,
) -> Result<(RedisConnection, String), RedisError> {
    const MAX_ATTEMPTS: u32 = 5;
    const BASE_BACKOFF: Duration = Duration::from_millis(100);

    let mut last_err: Option<RedisError> = None;
    for attempt in 0..MAX_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(BASE_BACKOFF * 2u32.pow(attempt - 1)).await;
        }
        match connect_verified_master_once(sentinel_addrs, master_name, config).await {
            Ok(verified) => return Ok(verified),
            Err(error) => {
                tracing::warn!(
                    master_name,
                    attempt,
                    error = %error,
                    "sentinel: no verified master yet, retrying"
                );
                last_err = Some(error);
            }
        }
    }

    Err(last_err
        .unwrap_or_else(|| RedisError::Redis("sentinel master discovery exhausted".to_string())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
    fn tls_server_names_strip_only_ipv6_brackets() {
        assert_eq!(tls_server_name("[::1]:26379"), "::1");
        assert_eq!(tls_server_name("[fe80::1]:26379"), "fe80::1");
        assert_eq!(tls_server_name("127.0.0.1:26379"), "127.0.0.1");
        assert_eq!(
            tls_server_name("sentinel.example.com:26379"),
            "sentinel.example.com"
        );
        assert_eq!(
            tls_server_name("sentinel.example.com"),
            "sentinel.example.com"
        );
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn protected_hop_authenticates_before_resp3_negotiation() {
        use futures::{SinkExt, StreamExt};
        use redis_tower::credentials::StaticCredentials;
        use redis_tower_core::RedisStream;
        use redis_tower_protocol::RespCodec;
        use tokio_util::codec::Framed;

        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let provider: Arc<dyn CredentialProvider> = Arc::new(StaticCredentials::password("secret"));
        let server_task = tokio::spawn(async move {
            let mut framed = Framed::new(RedisStream::Unix(server), RespCodec::new());
            let auth = framed.next().await.unwrap().unwrap();
            assert_eq!(auth.as_array().unwrap()[0].as_str(), Some("AUTH"));
            framed
                .send(Frame::SimpleString(Bytes::from_static(b"OK")))
                .await
                .unwrap();

            let hello = framed.next().await.unwrap().unwrap();
            assert_eq!(hello.as_array().unwrap()[0].as_str(), Some("HELLO"));
            framed
                .send(Frame::Map(vec![(
                    Frame::BulkString(Some(Bytes::from_static(b"proto"))),
                    Frame::Integer(3),
                )]))
                .await
                .unwrap();
        });

        let connection = RedisConnection::from_stream(RedisStream::Unix(client));
        let connection = finish_hop_setup(connection, Some(&provider)).await.unwrap();
        assert!(connection.is_resp3());
        server_task.await.unwrap();
    }

    /// Replies of a scripted peer standing in for a sentinel or a data node.
    #[derive(Clone)]
    struct FakeReplies {
        /// Address returned for `SENTINEL GET-MASTER-ADDR-BY-NAME`.
        master: Option<String>,
        /// Reply to `ROLE`.
        role: Frame,
    }

    fn role(name: &str) -> Frame {
        Frame::Array(Some(vec![Frame::BulkString(Some(Bytes::from(
            name.to_owned(),
        )))]))
    }

    fn first_arg(frame: &Frame) -> Vec<u8> {
        match frame {
            Frame::Array(Some(items)) => match items.first() {
                Some(Frame::BulkString(Some(name))) => name.to_ascii_uppercase(),
                _ => Vec::new(),
            },
            _ => Vec::new(),
        }
    }

    /// Spawn a RESP2 peer that answers the connection handshake, sentinel
    /// queries, and `ROLE` from `replies`. Returns its address and a counter
    /// of accepted connections.
    async fn spawn_fake(
        replies: FakeReplies,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        use futures::{SinkExt, StreamExt};
        use redis_tower_protocol::RespCodec;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio_util::codec::Framed;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepted);
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                let replies = replies.clone();
                tokio::spawn(async move {
                    let mut framed = Framed::new(stream, RespCodec::new());
                    while let Some(Ok(request)) = framed.next().await {
                        let reply = match first_arg(&request).as_slice() {
                            b"HELLO" => Frame::Error(Bytes::from_static(b"ERR unknown command")),
                            b"ROLE" => replies.role.clone(),
                            b"SENTINEL" => match &replies.master {
                                Some(master) => {
                                    let (host, port) = master.rsplit_once(':').unwrap();
                                    Frame::Array(Some(vec![
                                        Frame::BulkString(Some(Bytes::from(host.to_owned()))),
                                        Frame::BulkString(Some(Bytes::from(port.to_owned()))),
                                    ]))
                                }
                                None => Frame::Null,
                            },
                            _ => Frame::SimpleString(Bytes::from_static(b"OK")),
                        };
                        if framed.send(reply).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (addr, accepted, task)
    }

    async fn spawn_node(role_reply: Frame) -> String {
        spawn_fake(FakeReplies {
            master: None,
            role: role_reply,
        })
        .await
        .0
    }

    async fn spawn_sentinel(master: &str) -> String {
        spawn_fake(FakeReplies {
            master: Some(master.to_owned()),
            role: role("sentinel"),
        })
        .await
        .0
    }

    #[test]
    fn role_replies_classify_master_other_roles_and_refusals() {
        assert_eq!(classify_role_reply(&role("master")), MasterRole::Confirmed);
        assert_eq!(
            classify_role_reply(&role("slave")),
            MasterRole::Rejected("slave".into())
        );
        assert_eq!(
            classify_role_reply(&role("sentinel")),
            MasterRole::Rejected("sentinel".into())
        );
        assert!(matches!(
            classify_role_reply(&Frame::Null),
            MasterRole::Rejected(_)
        ));
        assert_eq!(
            classify_role_reply(&Frame::Error(Bytes::from_static(b"NOPERM no role"))),
            MasterRole::Unverified("NOPERM")
        );
        assert_eq!(
            classify_role_reply(&Frame::Error(Bytes::from_static(
                b"ERR Unknown command 'ROLE'"
            ))),
            MasterRole::Unverified("unknown command")
        );
        assert_eq!(
            classify_role_reply(&Frame::Error(Bytes::from_static(
                b"NOAUTH Authentication required"
            ))),
            MasterRole::Failed("NOAUTH")
        );
    }

    /// redis-rs #2427: a stale first sentinel that names a replica must not
    /// bind the client to it; the next sentinel's answer wins in the same pass.
    #[tokio::test]
    async fn stale_first_sentinel_is_skipped_for_the_next_answer() {
        let replica = spawn_node(role("slave")).await;
        let master = spawn_node(role("master")).await;
        let stale = spawn_sentinel(&replica).await;
        let good = spawn_sentinel(&master).await;

        let (_conn, addr) = connect_verified_master_once(
            &[stale.clone(), good.clone()],
            "mymaster",
            &SentinelConfig::default(),
        )
        .await
        .expect("the second sentinel names a verified master");
        assert_eq!(addr, master);

        // The retrying form must also ask beyond the first sentinel, rather
        // than re-asking it on every backoff attempt.
        let started = std::time::Instant::now();
        let (_conn, addr) = connect_verified_master_with_config(
            &[stale, good],
            "mymaster",
            &SentinelConfig::default(),
        )
        .await
        .unwrap();
        assert_eq!(addr, master);
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "no backoff was needed"
        );
    }

    #[tokio::test]
    async fn only_stale_sentinels_fail_with_the_reported_role() {
        let replica = spawn_node(role("slave")).await;
        let stale = spawn_sentinel(&replica).await;
        let error =
            match connect_verified_master_once(&[stale], "mymaster", &SentinelConfig::default())
                .await
            {
                Ok(_) => panic!("a replica must not be accepted as the master"),
                Err(error) => error,
            };
        assert!(error.to_string().contains("reports role slave"), "{error}");
    }

    #[tokio::test]
    async fn repeated_stale_answer_is_dialed_once_per_pass() {
        let (replica, replica_connections, _task) = spawn_fake(FakeReplies {
            master: None,
            role: role("slave"),
        })
        .await;
        let master = spawn_node(role("master")).await;
        let stale_a = spawn_sentinel(&replica).await;
        let stale_b = spawn_sentinel(&replica).await;
        let good = spawn_sentinel(&master).await;

        let (_conn, addr) = connect_verified_master_once(
            &[stale_a, stale_b, good],
            "mymaster",
            &SentinelConfig::default(),
        )
        .await
        .unwrap();
        assert_eq!(addr, master);
        assert_eq!(
            replica_connections.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
    }

    #[tokio::test]
    async fn role_errors_skip_unusable_masters() {
        for message in [
            b"NOAUTH Authentication required".as_slice(),
            b"BUSY running script",
            b"LOADING data",
            b"WRONGPASS invalid password",
        ] {
            let unusable = spawn_node(Frame::Error(Bytes::from_static(message))).await;
            let master = spawn_node(role("master")).await;
            let sentinels = [
                spawn_sentinel(&unusable).await,
                spawn_sentinel(&master).await,
            ];
            let (_, addr) =
                connect_verified_master_once(&sentinels, "mymaster", &SentinelConfig::default())
                    .await
                    .unwrap();
            assert_eq!(addr, master, "{message:?}");
        }
    }

    /// A least-privilege ACL user may be denied `ROLE`; that must not lock it
    /// out of a master that discovery reached before ROLE checks existed.
    #[tokio::test]
    async fn refused_role_trusts_the_sentinel_answer() {
        let node = spawn_node(Frame::Error(Bytes::from_static(
            b"NOPERM User has no permissions to run the 'role' command",
        )))
        .await;
        let sentinel = spawn_sentinel(&node).await;
        let (_conn, addr) =
            connect_verified_master_once(&[sentinel], "mymaster", &SentinelConfig::default())
                .await
                .unwrap();
        assert_eq!(addr, node);
    }

    /// A node that completes its connection setup and then never answers
    /// `ROLE`: a hung or half-failed former master.
    async fn spawn_silent_role_node() -> String {
        use futures::{SinkExt, StreamExt};
        use redis_tower_protocol::RespCodec;
        use tokio_util::codec::Framed;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut framed = Framed::new(stream, RespCodec::new());
                    while let Some(Ok(request)) = framed.next().await {
                        let reply = match first_arg(&request).as_slice() {
                            b"ROLE" => {
                                futures::future::pending::<()>().await;
                                unreachable!()
                            }
                            b"HELLO" => Frame::Error(Bytes::from_static(b"ERR unknown command")),
                            _ => Frame::SimpleString(Bytes::from_static(b"OK")),
                        };
                        if framed.send(reply).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        addr
    }

    /// Review finding: an unanswered `ROLE` from the first reported node must
    /// not stop discovery from reaching a later sentinel's healthy master.
    #[tokio::test]
    async fn silent_role_moves_on_to_the_next_sentinel() {
        let silent = spawn_silent_role_node().await;
        let master = spawn_node(role("master")).await;
        let first = spawn_sentinel(&silent).await;
        let second = spawn_sentinel(&master).await;

        let started = std::time::Instant::now();
        let (_conn, addr) = tokio::time::timeout(
            Duration::from_secs(5),
            connect_verified_master_once(
                &[first, second],
                "mymaster",
                &SentinelConfig {
                    node_check_timeout: Some(Duration::from_millis(200)),
                    ..SentinelConfig::default()
                },
            ),
        )
        .await
        .expect("discovery hung on a node that never answered ROLE")
        .unwrap();
        assert_eq!(addr, master);
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn unreachable_sentinels_report_that_none_responded() {
        let refused = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().to_string()
        };
        let error =
            match connect_verified_master_once(&[refused], "mymaster", &SentinelConfig::default())
                .await
            {
                Ok(_) => panic!("nothing is listening"),
                Err(error) => error,
            };
        assert!(
            error.to_string().contains("no sentinel responded"),
            "{error}"
        );
    }

    #[test]
    fn role_reports_master_detects_master() {
        let frame = Frame::Array(Some(vec![
            Frame::BulkString(Some(Bytes::from("master"))),
            Frame::Integer(12345),
        ]));
        assert!(role_reports_master(&frame));
    }

    #[test]
    fn role_reports_master_rejects_replica() {
        let frame = Frame::Array(Some(vec![
            Frame::BulkString(Some(Bytes::from("slave"))),
            Frame::BulkString(Some(Bytes::from("127.0.0.1"))),
        ]));
        assert!(!role_reports_master(&frame));
    }

    #[test]
    fn role_reports_master_is_case_insensitive_and_handles_garbage() {
        assert!(role_reports_master(&Frame::Array(Some(vec![
            Frame::SimpleString(Bytes::from("MASTER"))
        ]))));
        assert!(!role_reports_master(&Frame::Null));
        assert!(!role_reports_master(&Frame::Array(Some(vec![]))));
        assert!(!role_reports_master(&Frame::Array(None)));
    }

    #[test]
    fn parse_master_addr() {
        let frame = Frame::Array(Some(vec![
            Frame::BulkString(Some(Bytes::from("127.0.0.1"))),
            Frame::BulkString(Some(Bytes::from("6380"))),
        ]));
        assert_eq!(parse_addr_response(&frame).unwrap(), "127.0.0.1:6380");
    }

    #[test]
    fn parse_master_addr_null() {
        let frame = Frame::Null;
        assert!(parse_addr_response(&frame).is_err());
    }

    #[test]
    fn parse_replicas_empty() {
        let frame = Frame::Array(Some(vec![]));
        let addrs = parse_replicas_response(&frame).unwrap();
        assert!(addrs.is_empty());
    }

    #[test]
    fn parse_replicas_with_entries() {
        let replica = Frame::Array(Some(vec![
            Frame::BulkString(Some(Bytes::from("ip"))),
            Frame::BulkString(Some(Bytes::from("127.0.0.1"))),
            Frame::BulkString(Some(Bytes::from("port"))),
            Frame::BulkString(Some(Bytes::from("6381"))),
            Frame::BulkString(Some(Bytes::from("flags"))),
            Frame::BulkString(Some(Bytes::from("slave"))),
        ]));
        let frame = Frame::Array(Some(vec![replica]));
        let addrs = parse_replicas_response(&frame).unwrap();
        assert_eq!(addrs, vec!["127.0.0.1:6381"]);
    }

    #[test]
    fn parse_replicas_with_resp3_map_entries() {
        // RESP3 returns each replica's info as a map rather than a flat array.
        let replica = Frame::Map(vec![
            (
                Frame::BulkString(Some(Bytes::from("ip"))),
                Frame::BulkString(Some(Bytes::from("127.0.0.1"))),
            ),
            (
                Frame::BulkString(Some(Bytes::from("port"))),
                Frame::BulkString(Some(Bytes::from("6381"))),
            ),
            (
                Frame::BulkString(Some(Bytes::from("flags"))),
                Frame::BulkString(Some(Bytes::from("slave"))),
            ),
        ]);
        let frame = Frame::Array(Some(vec![replica]));
        let addrs = parse_replicas_response(&frame).unwrap();
        assert_eq!(addrs, vec!["127.0.0.1:6381"]);
    }

    // -- SentinelConfig unit tests --

    #[test]
    fn sentinel_config_default_preserves_connection_defaults() {
        let config = SentinelConfig::default();
        assert!(config.sentinel_credentials.is_none());
        assert!(config.node_credentials.is_none());
        assert_eq!(config.resp_limits, RespLimits::default());
        #[cfg(any(feature = "tls-rustls", feature = "tls-native-tls"))]
        {
            assert!(config.sentinel_tls.is_none());
            assert!(config.node_tls.is_none());
        }
    }

    #[test]
    fn sentinel_config_clone_is_independent() {
        use redis_tower::credentials::StaticCredentials;
        let config = SentinelConfig {
            sentinel_credentials: Some(Arc::new(StaticCredentials::password("s"))),
            ..SentinelConfig::default()
        };
        let cloned = config.clone();
        assert!(cloned.sentinel_credentials.is_some());
    }
}
