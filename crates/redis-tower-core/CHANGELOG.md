# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- redacted, typed `ConnectionSetup` policies and `ConnectionConfig::with_client_name`
  for fail-closed setup after authentication, database selection, and RESP negotiation
- provided `FromFrame::from_frame_elements` and `FromFrame::from_frame_map`
  hooks, which `Vec<T>` now decodes through; `(A, B)` overrides them so
  `Vec<(K, V)>` reads a RESP2 flat `[k, v, ...]` array, a RESP3 `[[k, v], ...]`
  array, and a RESP3 map alike. Existing `FromFrame` impls are unaffected

### Fixed

- keep strict Clippy compatible with rustls 0.23.48 by isolating its ring
  provider deprecation allowance to one private helper; the explicit provider,
  cipher suites, and certificate-verification policies are unchanged
- use Redis fpconv's digit selection for RESP3 doubles decoded as `String`
  or `Bytes`, including rounding-boundary scores such as `1e23` and `-1e23`
  whose RESP2 text differs from Rust's shortest decimal representation
- replace native-tls default trust roots with every CA in a custom PEM bundle,
  requiring native-tls 0.2.16 or newer
- honor `danger_accept_invalid_hostnames(true)` on the rustls backend; it was
  silently ignored, so hostname verification stayed on. The bypass skips only
  the hostname / IP match: the chain, validity period, and handshake signature
  are still verified against the trust roots
- cache rustls native roots and loading failures once per process, retaining
  loader diagnostics when no native roots can be loaded and the webpki fallback
  for an empty native store
- decode `FromFrame` values the same way under RESP2 and RESP3: `String` and
  `Bytes` accept RESP3 doubles, including the `inf`/`-inf`/`nan` special
  floats, which RESP2 sends as bulk strings, and render them in Redis's own
  notation (`3`, `0.00001`, `1e+20`) so the text matches the RESP2 reply;
  `Vec<T>` accepts a RESP3 map,
  flattened to the RESP2 `[k, v, ...]` order; and `HashMap<K, V>` accepts the
  RESP3 array of `[k, v]` pairs (`ZRANGE ... WITHSCORES`). An array whose every
  element is a two-element array is now read as pairs rather than as a flat
  array of keys and values
- classify socket failures surfaced through the codec (connection reset,
  keepalive timeout, EOF part-way through a reply) as `RedisError::Connection`
  instead of `RedisError::Protocol`, so `is_connection_error()`, reconnect
  layers, and "outcome unknown" handling for dedicated connections see them;
  rejected RESP3 constructs remain protocol errors
- read replies while `execute_pipeline` is still writing, so a batch mixing a
  large reply with a large request no longer deadlocks against servers or
  proxies that stop reading while their replies go unread; this also covers
  `AutoPipelineService`, `MultiplexedClient`, and explicit pipelines
- return `RedisError::ConnectionClosed` from `negotiate_protocol`, `hello`,
  and URL setup steps on a connection whose transport an earlier failure
  consumed, instead of panicking
- end URL userinfo at the last `@`, so a raw `@` in a password no longer turns
  part of the password into the host shown in connection errors and spans
- stop echoing raw port, path-database, and IPv6 text in `InvalidUrl` errors,
  and redact the password in `RedisUrl`'s `Debug` output
- race the addresses a hostname resolves to (Happy Eyeballs style: families
  alternate, each attempt gets 250 ms before the next joins it, a refusal starts
  the next at once) under one `connect_timeout`, so a black-holed first address
  such as an unrouted IPv6 path no longer consumes the whole budget before a
  working address is tried (redis-rs #2161). A timeout shorter than the stagger
  splits the remaining budget evenly, so every address still starts in time

### Documentation

- `connect_with_config` and `connect_tls_with_config` apply `ConnectionSetup`
  before a caller can authenticate; document clearing the policy and calling
  `apply_setup` after manual `AUTH`

## [0.1.3](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-core-v0.1.2...redis-tower-core-v0.1.3) - 2026-10-01

### Added

- staged Redis URL connections for provider authentication before preserved
  database selection and RESP negotiation

### Fixed

- percent-decode authenticated Unix socket URLs and preserve URL credentials
  through connection setup
  ([#719](https://github.com/joshrotenberg/redis-tower/pull/719))
- normalize bracketed and unbracketed IPv6 hosts before rustls server-name
  validation ([#718](https://github.com/joshrotenberg/redis-tower/pull/718))

### Changed

- share refreshing credential-provider state across sessions so concurrent
  setup does not stampede the provider
  ([#732](https://github.com/joshrotenberg/redis-tower/pull/732))

## [0.1.2](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-core-v0.1.1...redis-tower-core-v0.1.2) - 2026-09-24

### Added

- support dedicated Cluster connections and binary Pub/Sub ([#693](https://github.com/joshrotenberg/redis-tower/pull/693))

## [0.1.1](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-core-v0.1.0...redis-tower-core-v0.1.1) - 2026-08-26

### Added

- cancellation-safe idle RESP3 push reads on `RedisConnection`, allowing an
  exclusive worker to route pushes and detect socket loss without waiting for
  the next command
- `WithDeadline<Cmd>` for carrying one absolute command deadline through
  middleware, retries, and resource acquisition
- structured, reference-counted reconnect failure causes so every waiter from
  one exhausted campaign retains the original error variant and metadata
- configurable TCP keepalive, connect timeout, protocol negotiation, and RESP
  decode limits through `ConnectionConfig` across TCP, TLS, URL, and existing
  stream connection paths
- public protocol negotiation on an established `RedisConnection`, including
  explicit RESP3-to-RESP2 switching for connection setup that must authenticate
  before sending `HELLO`

### Fixed

- percent-decode usernames, passwords, and bearer-style URL credentials before
  authentication, including reserved characters used by managed Redis tokens
- discard a connection after canceled or incomplete command I/O so a late
  response cannot be consumed by a later request, while retaining connections
  after complete Redis and response-conversion errors
- select rustls's `ring` crypto provider explicitly so feature unification with
  other rustls consumers cannot leave the process with ambiguous providers

## [0.1.0](https://github.com/joshrotenberg/redis-tower/releases/tag/redis-tower-core-v0.1.0) - 2026-06-05

### Added

- RedisError::Json variant and From<serde_json::Error> impl (closes #308) ([#385](https://github.com/joshrotenberg/redis-tower/pull/385))
- blanket RedisConvert impls for Vec<T: FromRedisBytes> and HashMap<String, V> (closes #296) ([#383](https://github.com/joshrotenberg/redis-tower/pull/383))
- connect timeout in ConnectionConfig, CommandTimeoutLayer Tower middleware (closes #300) ([#374](https://github.com/joshrotenberg/redis-tower/pull/374))
- CircuitBreakerLayer Tower middleware (closes #295) ([#363](https://github.com/joshrotenberg/redis-tower/pull/363))
- PipelineResults has_errors/into_typed_vec, TransactionResult committed/aborted helpers (closes #318, closes #304) ([#361](https://github.com/joshrotenberg/redis-tower/pull/361))
- CLIENT SETINFO, credential rotation, cluster routing strategies ([#233](https://github.com/joshrotenberg/redis-tower/pull/233))
- final audit round -- cluster NAT, TLS flex, pool health, 87 new tests, CI ([#226](https://github.com/joshrotenberg/redis-tower/pull/226))
- add LeastConnections dispatch strategy and fix CI issues
- add type conversion traits for Redis response values
- add error classification methods for retry policies
- Tower integration improvements (#103-#107)
- implement Service<Cmd> for ClusterConnection and SentinelConnection
- add FrameService, CommandAdapter, and CacheLayer for Tower-native CSC
- add RESP3 push infrastructure and client-side caching
- add RESP3 protocol support and test matrix
- add connection resilience (auto-reconnect, ResilientRedisClient)
- add TLS support (native-tls and rustls backends)
- [**breaking**] v2 rewrite -- workspace scaffold with core features
- add comprehensive TLS support for Redis connections

### Fixed

- structured reconnect/redirect/failover logs, non-idempotent retry guard, middleware unit tests (closes #303, #306, #340) ([#369](https://github.com/joshrotenberg/redis-tower/pull/369))
- TCP keepalive and reconnect backoff jitter (closes #331, #335) ([#359](https://github.com/joshrotenberg/redis-tower/pull/359))
- audit round 2 -- PubSub, RawCommand, errors, SCAN stream ([#225](https://github.com/joshrotenberg/redis-tower/pull/225))
- address 5 pre-release critical bugs ([#224](https://github.com/joshrotenberg/redis-tower/pull/224))
- [**breaking**] honor Tower backpressure contract in poll_ready
- resolve rustdoc broken intra-doc link warnings

### Other

- thread-safety docs, missing examples, #[deny(missing_docs)] (closes #337, #341, #343) ([#370](https://github.com/joshrotenberg/redis-tower/pull/370))
- surface MultiplexedClusterClient, add benchmarks, fix flaky tests ([#243](https://github.com/joshrotenberg/redis-tower/pull/243))
- clean up README, move examples, add licenses, remove stale files ([#204](https://github.com/joshrotenberg/redis-tower/pull/204))
- add tower-resilience integration guide and example
- comprehensive documentation rewrite
- fmt
- add feature gates for Redis Stack modules and 274 unit tests
- add crate metadata, module docs, and 10 runnable examples
- format
- add README with full API overview
- apply cargo fmt
- polish phase for v0.1.0 release
- initialize redis-tower experimental project skeleton
