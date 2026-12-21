# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- **Pre-1.0 source compatibility:** `VectorSetClient::links` returns
  `Option<Vec<Vec<SimilarityResult>>>`: one list per HNSW layer, ordered from
  the element's highest layer down to layer 0, and `None` for a missing set or
  element. The previous flat `Vec<SimilarityResult>` could not represent the
  per-layer reply and failed to parse it. The `Result<_, RedisError>` wrapper
  is unchanged. See the [VLINKS migration guide](../../docs/BINARY-DATA.md#vlinks-layered-results)
  for updated calls and selecting layer 0.

### Fixed

- read `TimeSeriesClient` sample values in both protocols: RESP2 simple
  strings (`+1.5`, `+NaN`), which failed every RESP2 sample read, and RESP3
  `nan`/`inf` special floats
- accept RESP2 nil bulk entries (`$-1`) in the JSONPath match arrays decoded by
  `JsonClient::arr_append`, `arr_len`, `str_len`, and `obj_keys`
- decode `TDigest::info` and the other probabilistic info float fields from
  integer replies (Redis 8 reports T-Digest weights as integers) and RESP3
  special floats
- render RESP3 special floats in `SearchClient` scalar fields

## [0.1.3](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-modules-v0.1.2...redis-tower-modules-v0.1.3) - 2026-10-01

### Changed

- run module behavior and redis-rs differential assertions in a path-filtered
  pull-request gate after verifying the actual server version and commands
- **Pre-1.0 source compatibility:** module keys, items, labels, suggestion
  strings/payloads, and Vector Set elements now use `CommandArg`/`Bytes`
  end-to-end instead of requiring or lossily producing UTF-8 `String` values;
  downstreams naming these concrete types must update when adopting 0.1.3

## [0.1.2](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-modules-v0.1.1...redis-tower-modules-v0.1.2) - 2026-09-24

### Other

- updated the following local packages: redis-tower

## [0.1.1](https://github.com/joshrotenberg/redis-tower/compare/redis-tower-modules-v0.1.0...redis-tower-modules-v0.1.1) - 2026-09-24

### Added

- support dedicated Cluster connections and binary Pub/Sub ([#693](https://github.com/joshrotenberg/redis-tower/pull/693))

## [0.1.0](https://github.com/joshrotenberg/redis-tower/releases/tag/redis-tower-modules-v0.1.0) - 2026-08-26

### Added

- RedisError::Json variant and From<serde_json::Error> impl (closes #308) ([#385](https://github.com/joshrotenberg/redis-tower/pull/385))
- TimeSeriesClient<C> with typed samples, labels, range queries (closes #344) ([#382](https://github.com/joshrotenberg/redis-tower/pull/382))
- BloomFilter, CuckooFilter, CountMinSketch, TopK, TDigest high-level clients (closes #348) ([#379](https://github.com/joshrotenberg/redis-tower/pull/379))
- SearchClient<C> with index lifecycle, typed search results, and suggest (closes #338) ([#378](https://github.com/joshrotenberg/redis-tower/pull/378))
- VectorSetClient<C> with KNN search, typed SimilarityResult, VADD/VREM/VSIM (closes #351) ([#380](https://github.com/joshrotenberg/redis-tower/pull/380))
- JsonClient<C> implementation with serde get/set/merge/arr/obj methods (closes #326) ([#381](https://github.com/joshrotenberg/redis-tower/pull/381))
- redis-tower-modules crate scaffold with feature-gated module client stubs (closes #312) ([#376](https://github.com/joshrotenberg/redis-tower/pull/376))
- [**breaking**] v2 rewrite -- workspace scaffold with core features
- add comprehensive TLS support for Redis connections

### Other

- #[ignore] integration tests for module clients (closes #394) ([#397](https://github.com/joshrotenberg/redis-tower/pull/397))
- surface MultiplexedClusterClient, add benchmarks, fix flaky tests ([#243](https://github.com/joshrotenberg/redis-tower/pull/243))
- clean up README, move examples, add licenses, remove stale files ([#204](https://github.com/joshrotenberg/redis-tower/pull/204))
- add tower-resilience integration guide and example
- comprehensive documentation rewrite
- add README with full API overview
- polish phase for v0.1.0 release
- initialize redis-tower experimental project skeleton
- make `JsonClient::path_exists` work with RedisJSON JSONPath responses
