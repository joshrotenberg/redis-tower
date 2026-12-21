# Redis client resource benchmark

`resource-bench` compares redis-tower, redis-rs, and Fred on the cost axes that
throughput benchmarks do not show:

- peak resident memory added by a configured number of independent live
  connections
- process CPU at a target GET rate with at most one outstanding GET per worker
- clean release-build time
- release binary size before and after `strip`

Each client is compiled into and run as a separate executable. A measurement
process therefore links exactly one subject client, and one client's runtime or
dependency graph cannot inflate another client's result.

## Live probes

Start Redis separately, then run each subject with the same environment:

```bash
redis-server --port 6481 --save '' --appendonly no

export REDIS_URL=redis://127.0.0.1:6481/
export RESOURCE_CONNECTIONS=100
export RESOURCE_TARGET_OPS_PER_SEC=5000
export RESOURCE_WARMUP_SECS=2
export RESOURCE_DURATION_SECS=10
export RESOURCE_DRAIN_TIMEOUT_MS=1000
export RESOURCE_PAYLOAD_BYTES=1024

cargo run -p resource-bench --release \
  --no-default-features --features client-redis-tower \
  --bin resource-redis-tower -- --json
cargo run -p resource-bench --release \
  --no-default-features --features client-redis-rs \
  --bin resource-redis-rs -- --json
cargo run -p resource-bench --release \
  --no-default-features --features client-fred \
  --bin resource-fred -- --json
```

Every connection is independently established and validates the fixture before
measurement. The probe divides `target_ops_per_sec * duration_secs` GET slots
among workers round-robin. Each worker waits for its previous GET to finish.
It can launch overdue requests back to back until the launch deadline. Other
workers never take over its slots.

- Subtract `attempted_ops` from the slot count to find how many GETs never
  started. Slow completions and scheduling delays can both cause a shortfall.
- Each attempt counts once. A validated response increments `successful_ops`.
  Command failures, misses and payload mismatches increment `errors`. The
  worker continues after a measured error. A warmup error aborts the probe.
- A GET still pending when the bounded drain expires counts in `cutoff_ops`.
  The probe drops that connection. After warmup it revalidates or replaces
  every connection before measuring CPU.

For example, with eight slots across two workers, one worker can stall on its
first GET while the other completes all four. If the stall outlasts the drain,
the report shows five attempts, four successes, one cutoff and zero errors.
Three slots never started.

`attempted_ops_per_sec` divides starts by the configured launch window.
`achieved_ops_per_sec` divides validated responses by wall time including the
drain. Neither rate tells you whether requests started on time.

The raw `REDIS_URL` is never serialized. `redis_endpoint` is always the literal
`<redacted>` marker, including for ordinary TCP URLs. This keeps credentials,
hostnames, ports, database numbers, Unix socket paths, and other deployment
details out of artifacts without relying on URL parsing or delimiter handling.

RSS comes from `getrusage(RUSAGE_SELF).ru_maxrss`. It is a process high-water
mark, not a live heap gauge. The reported connection delta subtracts a baseline
captured after runtime startup and amortizes fixed initialization over
`RESOURCE_CONNECTIONS`; use a sufficiently large, identical connection count.
CPU is user plus system process time divided by wall time and can exceed 100%
when work spans cores.

## Matched multiplexed profile

The direct `resource-redis-tower` baseline remains available. It is not the same
adapter as redis-rs' multiplexed driver. Schema **4** live reports distinguish
the adapter path, protocol selection, TCP policy, physical connections, per-socket
in-flight limit, explicit runtime workers and measurement model. Baselines retain
client/URL protocol defaults rather than claiming an observed negotiated protocol;
Fred's baseline socket defaults are labeled uninspected, never matched. Unix
baselines record their transport and mark TCP settings inapplicable.

For a matched comparison, run these separately against the same Redis instance:

```bash
export REDIS_URL='redis://127.0.0.1:6481/?protocol=resp2'
export RESOURCE_PROFILE=matched-mux-resp2-v1
export RESOURCE_RUNTIME_WORKERS=2
# Use the same RESOURCE_* workload settings from Live probes above.
cargo run -p resource-bench --release --locked \
  --no-default-features --features client-redis-tower \
  --bin resource-redis-tower-mux -- --json
cargo run -p resource-bench --release --locked \
  --no-default-features --features client-redis-rs \
  --bin resource-redis-rs -- --json
unset RESOURCE_PROFILE
```

This profile requires TCP with exactly one explicit `protocol=resp2` URL selector;
TLS, Unix, extra query parameters/fragments, missing/duplicate/conflicting
protocol selectors and direct/Fred
subjects are rejected before measurement. Both multiplexed paths use TCP_NODELAY
and keepalive with 60-second idle, 10-second interval and three probes (probe count
is unavailable on Windows). The profile explicitly matches redis-rs socket
settings to Tower's. The baseline keeps the redis-rs defaults.
Two runtime workers are the default for every live subject; the explicit
`RESOURCE_RUNTIME_WORKERS` setting overrides any ambient `TOKIO_WORKER_THREADS`.

The matched profile leaves client response timeouts at their defaults. For
example, redis-rs 1.7.0 uses 500 ms and Tower's multiplexed client has no
default response timeout. A slow GET can register as a client error on one
path while the other keeps waiting until a reply or the probe's drain deadline.

Each worker opens an independent physical connection. This completion-gated
schedule cannot measure many concurrent callers sharing one socket, latency
under independent arrivals or maximum throughput.

Repeat samples in alternating order. Retain raw JSON/stderr, source,
lockfile, dependency feature graph, Redis configuration, toolchain and host
load/power conditions. Peak RSS is not a live allocation gauge. Shared-host smokes
are diagnostics, not client rankings or proof of a regression.

`validate-probe-result.jq` rejects unsupported/missing/misidentified policies and
inconsistent accounting. It requires zero errors and cutoffs but accepts fewer
starts than scheduled. Check actual starts and completions before comparing
CPU at a given load, even when both reports pass validation.

Weekly CI retains the baselines and the matched pair. It checks that the pair
has identical workload, runtime and socket policies.
The matched subject shares the tower dependency feature selection; the separate
clean-build probe below continues to measure the original three baseline binaries.

## Clean builds and binary size

The build probe resolves and fetches the workspace once outside the timer, then
creates a new target directory for every sample. It builds only one subject
feature and binary, records elapsed wall time, copies and strips the binary,
then removes the isolated target directory. The JSON records the resolved
client versions alongside the toolchain and repository SHA:

```bash
# Three cold builds per client by default. This is intentionally slow.
RESOURCE_BUILD_RUNS=3 cargo run -p resource-bench --release \
  --no-default-features --features build-measure \
  --bin resource-build-measure -- --json
```

Every subject dependency disables default features. The exact selections are:

| subject | dependency defaults | explicit dependency features |
| --- | --- | --- |
| redis-tower | disabled | none |
| redis-rs | disabled | `tokio-comp` |
| Fred | disabled | `i-keys` |

The live and build JSON both record these selections. The build report also
records the workspace-relative Git SHA and dirty state, SHA-256 of the exact
generated `Cargo.lock`, and a normalized, bounded `cargo tree` containing
normal, build, and feature edges for each subject. Workspace paths are written
as `$WORKSPACE`, so equivalent checkouts produce the same graph. The weekly
artifact retains the lockfile next to the JSON, since this workspace does not
commit `Cargo.lock`.

Clean-build target directories are registered before creation and removed by
RAII on ordinary errors. The build-only signal handler also removes every
registered directory on SIGINT or termination signals, after stopping and
draining the active compiler or strip process group. SIGKILL cannot be handled;
after a killed run, inspect and remove only stale
`redis-tower-resource-build-*` directories whose owning process is gone.
When capturing JSON manually, redirect stdout outside the checkout if
`git_dirty` must describe only source changes.

Preserve these selections when comparing results. Record the host, Rust
toolchain, repository SHA, power state, and background workload with published
results. Run on an otherwise-idle dedicated host; GitHub-hosted smoke artifacts
are useful for detecting broken probes, not for declaring small winners.

## Short smoke

```bash
RESOURCE_CONNECTIONS=4 \
RESOURCE_TARGET_OPS_PER_SEC=100 \
RESOURCE_WARMUP_SECS=0 \
RESOURCE_DURATION_SECS=1 \
cargo run -p resource-bench --release \
  --no-default-features --features client-redis-tower \
  --bin resource-redis-tower -- --json

RESOURCE_BUILD_RUNS=1 cargo run -p resource-bench --release \
  --no-default-features --features build-measure \
  --bin resource-build-measure -- --json
```

Both outputs use a versioned JSON schema. Measurements are informational and
have no pass/fail performance threshold.
