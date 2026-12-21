# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- connection-setup/client-name builder policies replayed on discovery, masters,
  replicas, redirected/topology-created nodes, dedicated sockets, and replacements
- `MultiplexedClusterClient::shutdown_handle()` returning a cloneable
  `ClusterShutdownHandle` with `shutdown()`, `shutdown_timeout(grace)`, and
  `abort()`. Unlike `shutdown(self)`, which acts only on the final clone, it
  stops admission across every clone, keeps topology refreshes from installing
  new node services, and joins every per-node worker, so a host whose router
  holds clones can still tear the client down deterministically
  (redis-developer/redis-database-mcp-rs#125). Workers a topology refresh
  builds are registered as they are created. Aborting cancels background and
  explicit refreshes and prevents late handshakes from starting more workers

### Changed

- a per-node worker fails queued and new commands with `ConnectionClosed`
  after its first failed reconnect attempt instead of holding them until its
  reconnect budget runs out, so the topology refresh that heals a dead node
  starts sooner

### Fixed

- reject blocking commands and other commands that break a shared per-node
  connection (subscriptions, `MONITOR`, `RESET`, `HELLO`, `QUIT`, `CLIENT
  REPLY`, stand-alone `MULTI`/`EXEC`/`WATCH`) in `MultiplexedClusterClient`
  before dispatch. Pipelines validate every node batch before sending any
  writes, including those routed to a different node
- move `MultiplexedClusterClient`'s keyless-command default node to a surviving
  master when a topology refresh prunes it; previously a failover or scale-in
  of the first-listed master made PING, INFO, DBSIZE, and other keyless
  commands fail with `ConnectionClosed` until the client was rebuilt
- reject a topology refresh in which a node reports no slot owners (for
  example after restarting without `nodes.conf`) instead of committing it and
  pruning every node service, and keep the caller's seed as a last-resort
  discovery source so a client whose services are all gone can still recover
- reject out-of-range slots and ports in `CLUSTER SLOTS` and `MOVED`/`ASK`
  replies instead of truncating them with `as u16`; a negative or ≥16384 slot
  panicked while indexing the slot table, and port 70000 silently became 4464
- route `XINFO` and `XGROUP` subcommands by their stream key; they were hashed
  by the subcommand name, costing a MOVED and a topology refresh per call and
  failing outright on connections built with `max_redirects(0)`
- recognize `HMSET`, `SDIFFCARD`, `SUNIONCARD`, `LMOVEM`, `BLMOVEM`, and the
  `XREAD`/`XREADGROUP` `MAXCOUNT`, `MAXSIZE`, and `CLAIM` options in
  `extract_keys`, so `common_slot` and pipeline routing no longer reject or
  misroute them

## [0.1.4](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-cluster-v0.1.3...redis-tower-cluster-v0.1.4) - 2026-10-01

### Added

- binary-safe routing inputs from `CommandArg` across typed command families
  ([#721](https://github.com/joshrotenberg/redis-tower/pull/721),
  [#726](https://github.com/joshrotenberg/redis-tower/pull/726))

### Fixed

- normalize IPv6 TLS server names through the shared core transport path
  ([#718](https://github.com/joshrotenberg/redis-tower/pull/718))

### Changed

- make Cluster TLS conformance use a real TLS-only three-node cluster with
  trusted test certificates and fail-closed CI activation for both TLS backends
- share refreshing credential-provider state across node sessions to avoid
  concurrent refresh stampedes
  ([#732](https://github.com/joshrotenberg/redis-tower/pull/732))

## [0.1.3](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-cluster-v0.1.2...redis-tower-cluster-v0.1.3) - 2026-09-24

### Fixed

- *(cluster)* support TLS connections over IPv6 ([#697](https://github.com/joshrotenberg/redis-tower/pull/697))

## [0.1.2](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-cluster-v0.1.1...redis-tower-cluster-v0.1.2) - 2026-09-24

### Added

- support dedicated Cluster connections and binary Pub/Sub ([#693](https://github.com/joshrotenberg/redis-tower/pull/693))

## [0.1.1](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-cluster-v0.1.0...redis-tower-cluster-v0.1.1) - 2026-08-26

### Added

- adaptive replica-read routing across direct and multiplexed clients, with
  explicit AZ mappings, EWMA latency feedback, health-aware ejection, timed
  recovery, and a max-ejection floor; writes and master reads are unchanged
  (#485)
- provider-backed setup now force-refreshes once after an authentication
  rejection, and direct/shared multiplexed Cluster clients can apply streamed
  credentials to every established node connection (#475)
- dedicated reconnecting Cluster Pub/Sub connections: regular subscriptions
  pinned to an explicit node, and same-slot sharded subscriptions that follow
  committed ownership changes; `SPUBLISH` remains on the normal slot-routed
  command path (#441)
- node-grouped `ClusterPipeline` execution with per-command redirect handling,
  explicit cross-slot `MGET`/`MSET`/`DEL` helpers, and slot-pinned
  WATCH/MULTI/EXEC support on `ClusterConnection` and `ClusterClient`; keyed
  transactions fail closed on unknown ownership, never replay redirects, and
  reject closure-based transaction helpers before WATCH
- reusable 3-master/3-replica live-cluster fixtures, deterministic ASK/MOVED
  reshard coverage, explicit replica-promotion validation, and cluster churn
  benchmark reporting
- end-to-end typed command deadlines across routing, node lookup, redirects,
  retries, and pinned-node execution for direct and multiplexed clients
- multiplexed cluster redirect and topology-refresh tracing, plus opt-in bounded per-node latency labels
- configurable RESP decode limits across cluster discovery, node connections, topology refreshes, and reconnects
- full `ConnectionConfig` and explicit RESP2/RESP3 selection on the ordinary
  cluster builders, retained across discovery, redirects, topology refreshes,
  and reconnects; the cached builder forces RESP3
- revisioned master/slot topology changes and slot-scoped cache epochs for
  topology-aware client-side caching
- cloneable `CachedMultiplexedClusterClient` with one shared slot-aware cache,
  Broadcast/ServerDefault/OptIn tracking modes, atomic OptIn and ASK dispatch
  (ASK safely bypasses cache fill), and
  one RESP3 invalidation receiver per current master;
  receiver/data loss and topology coverage reconfiguration fail closed with a
  full clear, while slot epochs immediately reject stale in-flight fills after
  ownership changes. Replica read preferences are rejected until equivalent
  invalidation coverage exists

### Fixed

- preserve percent-decoded credentials and TLS settings from cluster URLs
  across discovery, node setup, redirects, and reconnects
- require a finite client-side cache TTL for Cluster before connecting, so an
  unobserved empty-slot ownership change cannot leave an old-owner cached miss
  stale indefinitely; standalone cached clients still permit disabling TTL
- authenticate protected cluster nodes before final RESP negotiation so Auto
  and forced RESP3 do not silently remain on RESP2 after a pre-auth `NOAUTH`
- count `max_redirects` as actual redirect/transient follow-ups after the
  initial attempt, including chained ASK/MOVED responses, without target setup
  or backoff after the budget is exhausted
- quarantine a direct node connection after canceled or incomplete command I/O,
  and send `ASKING` with its redirected command as one atomic exchange
- route both MIGRATE forms by their source key and keep keyless server/operations families on the default node
- route Redis 8.8 Array reads to replicas while keeping all mutating `AR*` commands on masters
- route MSETEX by its numkeys-prefixed key list, classify HOTKEYS as keyless, and allow DIGEST replica reads
- route FT.HYBRID, FT.EXPLAIN, FT.EXPLAINCLI, FT.PROFILE, FT.TAGVALS, VISMEMBER, and VRANGE through read-only cluster paths

## [0.1.0](https://github.com/joshrotenberg/redis-tower/releases/tag/redis-tower-cluster-v0.1.0) - 2026-06-05

### Added

- RedisExecutor impls for ClusterConnection and SentinelConnection, ConnectionPool tests ([#259](https://github.com/joshrotenberg/redis-tower/pull/259)) ([#286](https://github.com/joshrotenberg/redis-tower/pull/286))
- TLS for ClusterConnection + automated TLS cluster harness ([#244](https://github.com/joshrotenberg/redis-tower/pull/244))
- TLS support for MultiplexedClusterClient ([#236](https://github.com/joshrotenberg/redis-tower/pull/236))
- MultiplexedClusterClient for redis-tower-cluster ([#235](https://github.com/joshrotenberg/redis-tower/pull/235))
- CLIENT SETINFO, credential rotation, cluster routing strategies ([#233](https://github.com/joshrotenberg/redis-tower/pull/233))
- final audit round -- cluster NAT, TLS flex, pool health, 87 new tests, CI ([#226](https://github.com/joshrotenberg/redis-tower/pull/226))
- implement Service<Cmd> for ClusterConnection and SentinelConnection
- shared command test macro for standalone/cluster matrix
- add redis-test-harness crate and run cluster integration tests
- add read preference, ClusterClient, and readonly routing
- add MOVED/ASK redirect handling to cluster connection
- add redis-tower-cluster crate with slot routing and topology
- [**breaking**] v2 rewrite -- workspace scaffold with core features
- add comprehensive TLS support for Redis connections

### Fixed

- structured reconnect/redirect/failover logs, non-idempotent retry guard, middleware unit tests (closes #303, #306, #340) ([#369](https://github.com/joshrotenberg/redis-tower/pull/369))
- cluster MOVED/ASK topology refresh, topology_mut, CROSSSLOT and redirect tests (closes #317, #327, #333) ([#367](https://github.com/joshrotenberg/redis-tower/pull/367))
- [**breaking**] honor Tower backpressure contract in poll_ready
- rewrite test harness to sync process management

### Other

- thread-safety docs, missing examples, #[deny(missing_docs)] (closes #337, #341, #343) ([#370](https://github.com/joshrotenberg/redis-tower/pull/370))
- replace test harness server lifecycle with redis-server-wrapper ([#248](https://github.com/joshrotenberg/redis-tower/pull/248))
- bump MSRV to 1.88, apply let-chain suggestions ([#247](https://github.com/joshrotenberg/redis-tower/pull/247))
- surface MultiplexedClusterClient, add benchmarks, fix flaky tests ([#243](https://github.com/joshrotenberg/redis-tower/pull/243))
- clean up README, move examples, add licenses, remove stale files ([#204](https://github.com/joshrotenberg/redis-tower/pull/204))
- add tower-resilience integration guide and example
- comprehensive documentation rewrite
- add crate metadata, module docs, and 10 runnable examples
- format
- add README with full API overview
- comprehensive cluster unit test coverage
- polish phase for v0.1.0 release
- initialize redis-tower experimental project skeleton
