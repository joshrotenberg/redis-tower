# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `ZRangeWithScores` for ascending rank ranges with member scores (#782)
- `LPos::with_count`, returning an `LPosCount` command whose response is
  `Vec<i64>`, for `LPOS ... COUNT`. `LPos::count` remains, but its
  `Option<i64>` response cannot hold the list Redis returns, so its docs and
  parse error now point to `LPos::with_count`
- `JsonSet::with_outcome`, returning a `JsonSetWithOutcome` command whose
  `SetStatus` response tells an applied write from one Redis left undone (an
  unmet `NX`/`XX` condition, or a path whose parent does not exist) in both
  protocols
- `JsonArrPop::all_matches`, returning a `JsonArrPopAll` command whose
  response holds the popped value for every array a JSONPath matched
- `StreamEntry::is_deleted` for pending entries whose payload was removed with
  `XDEL` after delivery
- `Set::exat`, `pxat`, `keep_ttl` and Redis 8.4+ value and digest comparisons
  with conditional outcomes, including when requesting the old value (#785)

### Changed

- **Pre-1.0 source compatibility:** `VLinks`'s response is now
  `Option<Vec<Vec<(Bytes, Option<f64>)>>>`: one neighbor list per HNSW layer,
  ordered from the element's highest layer down to layer 0, and `None` for a
  missing key or element. The previous flat `Vec<(Bytes, Option<f64>)>` could
  not represent the per-layer reply and failed to parse on both protocols.
  See the [VLINKS migration guide](../../docs/BINARY-DATA.md#vlinks-layered-results)
  for updated calls, missing results, and selecting layer 0.

### Fixed

- redact the `AUTH`/`AUTH2` password in `Migrate`'s `Debug` output
- report `is_blocking() == true` for `Wait` and `WaitAof`: both hold the
  connection until replicas (or the AOF) acknowledge or the timeout ends, and
  a zero timeout that cannot be met never returns
- accept RESP3 `inf`, `-inf`, and `nan` doubles, which the codec decodes to
  `Frame::SpecialFloat`, in every typed double reply: `ZSCORE`, `ZMSCORE`,
  `ZINCRBY`, `ZADD ... INCR`, every `*WithScores` read, `ZPOPMIN`/`ZPOPMAX`,
  `BZPOPMIN`/`BZPOPMAX`, `ZMPOP`/`BZMPOP`, `GEODIST`, `GEOPOS`, the T-Digest
  quantile/min/max/CDF family, `VEMB`, and `VSIM`. Several of these commands
  pop or change data before replying, so the parse error lost the result
- parse `ZPOPMIN`/`ZPOPMAX` with `count`, which RESP3 sends as nested
  `[[member, score], ...]` pairs
- accept RESP3 null and set replies from `SPOP` and `SRANDMEMBER`
- accept the RESP2 nil bulk reply from `LPOS` when nothing matches
- return `Ok(())` when `JSON.SET` replies null under RESP2 (`$-1`: an unmet
  `NX`/`XX` condition or a missing parent path), as RESP3 already did
- parse RESP3 `JSON.NUMINCRBY` replies, rendering the typed values into the
  JSON text RESP2 returns: numbers formatted as RedisJSON formats them
  (`0.00001`, `1e20`, `3.0`), and the last numeric match for a legacy path;
  the increment was applied before the error
- unwrap the single match of a `$` JSONPath `JSON.ARRPOP` reply, and point at
  `JsonArrPop::all_matches` when a path matched several arrays
- parse `XREADGROUP` pending history that contains entries deleted after
  delivery (`[id, nil]`), which failed the whole read and left the entries
  impossible to acknowledge

## [0.1.3](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-commands-v0.1.2...redis-tower-commands-v0.1.3) - 2026-10-01

### Added

- additive `Set::with_outcome` response mode that preserves applied versus
  rejected `NX`/`XX` status independently from missing, empty, binary, or
  unrequested previous values
  ([#731](https://github.com/joshrotenberg/redis-tower/pull/731))
- binary-safe `CommandArg` inputs across every opaque typed position in core,
  scripting, Pub/Sub, server, and feature-gated module command families,
  including exact-byte stream response names
  ([#721](https://github.com/joshrotenberg/redis-tower/pull/721),
  [#726](https://github.com/joshrotenberg/redis-tower/pull/726))
- binary-safe cached-script helpers for KEYS and ARGV

### Changed

- **Pre-1.0 source compatibility:** common command constructors now use
  `Into<CommandArg>` instead of `Into<String>`. Opaque response positions use
  `Bytes` instead of lossy `String` values, including stream/group/consumer
  names, `PING` messages, and Search tag values. Downstreams that name these
  concrete types must update when adopting 0.1.3.

## [0.1.2](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-commands-v0.1.1...redis-tower-commands-v0.1.2) - 2026-09-24

### Added

- support dedicated Cluster connections and binary Pub/Sub ([#693](https://github.com/joshrotenberg/redis-tower/pull/693))

## [0.1.1](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-commands-v0.1.0...redis-tower-commands-v0.1.1) - 2026-08-26

### Added

- `CLIENT TRACKING` redirect and `NOLOOP` options, binary-safe prefixes, and
  mutually compatible tracking-mode builders
- typed builders for the remaining server and operations sweep: MIGRATE, MODULE LOAD/LOADEX/UNLOAD, MEMORY PURGE/MALLOC-STATS, LATENCY HISTOGRAM/DOCTOR, ACL USERS, FUNCTION KILL, COMMAND/GETKEYSANDFLAGS, and MONITOR
- complete typed-builder coverage for the Redis 8.8 Array data type's 18 `AR*` commands, including typed scan, grep, metadata, and aggregate responses
- generated Redis 8.8 typed-command conformance report with CI drift detection
- Redis 8.x builders for DELEX, DIGEST, MSETEX, INCREX, XCFGSET, XIDMPRECORD, XNACK, and the HOTKEYS command family
- `FtHybrid` text/vector fusion, `FtExplain`/`FtExplainCli` plan inspection, and `VIsMember`/`VRange` membership and lexicographical range builders, completing typed-builder coverage for the scoped Search and Vector Set command names

### Fixed

- accept RedisJSON's nested JSONPath match arrays in `JSON.TYPE` responses

## [0.1.0](https://github.com/joshrotenberg/redis-tower/releases/tag/redis-tower-commands-v0.1.0) - 2026-06-05

### Added

- deprecated sorted-set range variants (ZREVRANGE, ZRANGEBYLEX, ZREVRANGEBYLEX, ZREVRANGEBYSCORE) (closes #310) ([#387](https://github.com/joshrotenberg/redis-tower/pull/387))
- XSETID command builder in streams.rs (closes #328) ([#386](https://github.com/joshrotenberg/redis-tower/pull/386))
- JsonClient<C> implementation with serde get/set/merge/arr/obj methods (closes #326) ([#381](https://github.com/joshrotenberg/redis-tower/pull/381))
- add bulk-insert constructors for HSet and ZAdd (closes #289, #323) ([#356](https://github.com/joshrotenberg/redis-tower/pull/356))
- CLIENT SETINFO, credential rotation, cluster routing strategies ([#233](https://github.com/joshrotenberg/redis-tower/pull/233))
- final audit round -- cluster NAT, TLS flex, pool health, 87 new tests, CI ([#226](https://github.com/joshrotenberg/redis-tower/pull/226))
- add LeastConnections dispatch strategy and fix CI issues
- add Redis Stack module commands (JSON, Search, probabilistic, TimeSeries)
- add auto-pipelining service and managed stream consumer
- add CLIENT, CONFIG, ACL, diagnostics, and PUBSUB commands
- add 29 commands for strings, lists, sets, sorted sets, keys, and server
- *(commands)* add cluster administration commands closes #143
- add blocking commands (BLPOP, BRPOP, BLMOVE, BZPOPMIN, BZPOPMAX)
- add SCAN family commands (SCAN, SSCAN, HSCAN, ZSCAN)
- add Geo, HyperLogLog, and Bitmap command categories
- fill 44 missing commands across existing categories
- *(commands)* add Lua scripting and Functions commands closes #114
- *(commands)* add sharded pub/sub and hash field expiration commands closes #119
- *(commands)* add vector set commands (Redis 8+) closes #121
- add RESP3 push infrastructure and client-side caching
- add RESP3 protocol support and test matrix
- add MockConnection for unit-testing parse_response
- add remaining commands from #54
- add hash, list, set, and sorted set commands
- [**breaking**] v2 rewrite -- workspace scaffold with core features
- add comprehensive TLS support for Redis connections

### Fixed

- structured reconnect/redirect/failover logs, non-idempotent retry guard, middleware unit tests (closes #303, #306, #340) ([#369](https://github.com/joshrotenberg/redis-tower/pull/369))
- audit round 2 -- PubSub, RawCommand, errors, SCAN stream ([#225](https://github.com/joshrotenberg/redis-tower/pull/225))
- CI test failures for vector sets, RESP3 VInfo, and doc links
- resolve CI failures in test harness and formatting
- resolve rustdoc broken intra-doc link warnings

### Other

- proptest command-builder frame properties (closes #347) ([#388](https://github.com/joshrotenberg/redis-tower/pull/388))
- add #[must_use], # Errors, doc links, and constructor docs (closes #294, #319, #324, #330) ([#354](https://github.com/joshrotenberg/redis-tower/pull/354))
- OBJECT subcommand family integration tests ([#261](https://github.com/joshrotenberg/redis-tower/pull/261)) ([#275](https://github.com/joshrotenberg/redis-tower/pull/275))
- BLMOVE integration test ([#263](https://github.com/joshrotenberg/redis-tower/pull/263)) ([#273](https://github.com/joshrotenberg/redis-tower/pull/273))
- surface MultiplexedClusterClient, add benchmarks, fix flaky tests ([#243](https://github.com/joshrotenberg/redis-tower/pull/243))
- clean up README, move examples, add licenses, remove stale files ([#204](https://github.com/joshrotenberg/redis-tower/pull/204))
- add tower-resilience integration guide and example
- comprehensive documentation rewrite
- add feature gates for Redis Stack modules and 274 unit tests
- add crate metadata, module docs, and 10 runnable examples
- Merge pull request #167 from joshrotenberg/arsenale/143-cluster-administration-command
- Merge pull request #128 from joshrotenberg/automation/111-v2-streams-commands-xadd-xread-xreadgrou
- Merge pull request #123 from joshrotenberg/automation/121-v2-vector-sets-redis-8
- add README with full API overview
- polish phase for v0.1.0 release
- initialize redis-tower experimental project skeleton
