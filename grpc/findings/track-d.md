# Findings: Track D (M4 stack demo, M6 measurements)

"Evidence" names the code, test or command that shows each point. Anything
not built or not measured is labelled so. Versions: tonic 0.14.11, tower
0.5.3, hyper 1.13.1, rustc 1.97.0, Redis 7.0.15.

## Summary

| # | Finding | Kind |
|---|---|---|
| 1 | `routes(backend)` mounts beside another service under one layer stack with no adapter code | worked as hoped |
| 2 | The same stack value serves TCP, a Unix socket, an in-memory pipe, and direct calls | worked as hoped |
| 3 | A generated client accepts the tower service in place of a channel; no HTTP/2 needed | worked as hoped |
| 4 | A tower layer sees a call end at the response headers; everything later needs a body wrapper | tower |
| 5 | `ConcurrencyLimit` does not count open streams | tower |
| 6 | `Timeout` does not bound a stream, and its error is not a gRPC status | tower / tonic |
| 7 | The same layer error reaches the caller as `INTERNAL` over HTTP/2 and `UNKNOWN` in-process | tonic |
| 8 | A layer that drops futures (a timeout) makes handler cancel-safety visible | tower |
| 9 | A cancelled stream reaches a layer only as a dropped body, and later over HTTP/2 | tonic / HTTP/2 |
| 10 | A hand-written service needs about 60 lines and no build script | tonic |
| 11 | Mounting into `Routes` requires `Error = Infallible`; layering over `Routes` does not | tonic |
| 12 | `serve_with_incoming` ignores `tcp_nodelay` | tonic |
| 13 | In-process direct calls cost about 1.2x to 1.3x direct redis-tower latency | measured |
| 14 | Any HTTP/2 hop costs about 3x to 4x latency and most of the concurrent throughput | measured |
| 15 | The in-memory pipe is not faster than a socket | measured |

## What was built

| Path | What it is |
|---|---|
| `examples/stack.rs` | One stack, four transports, one scenario, checked |
| `examples/support/toy.rs` | `toy.v1.Echo/Say`, written by hand, no proto |
| `examples/support/counter.rs` | `CountLayer`: per-method counts, with a response-body wrapper |
| `examples/support/transport.rs` | `tcp`, `unix`, `duplex`: each serves any tower service and returns a `Channel` |
| `benches/transports.rs` | The M6 harness |

```sh
cargo run --example stack     # starts redis-server on port 6521, or honours REDIS_URL
cargo test --example stack    # the same run as a test (1 test)
cargo test --benches          # smoke pass of the benchmark
```

The example is registered with `test = true`, so plain `cargo test` builds it
with the test harness and runs it: 70 tests in total, 69 from Tracks A and B
plus this one.

The stack:

```text
CountLayer                      custom
  └─ TimeoutLayer (250 ms)      stock tower
       └─ ConcurrencyLimitLayer (2)   stock tower
            └─ Routes
                 ├─ redistower.v1.*   routes(backend)
                 └─ toy.v1.Echo
```

Output of one transport (the other three differ only in the SCAN frame count
and the last line):

```text
== tcp ==
method                             calls responses errors frames  ok failed abandoned
/redistower.v1.Keys/Scan               1         1      0      5   1      0         0
/redistower.v1.PubSub/Publish          1         1      0      1   1      0         0
/redistower.v1.PubSub/Subscribe        3         3      0      6   0      0         3
/redistower.v1.Strings/Get             1         1      0      1   1      0         0
/redistower.v1.Strings/Set            25        25      0     25  25      0         0
/toy.v1.Echo/Say                       8         7      1      7   7      0         0
limit 2: 3 streams open at once; peak concurrent toy calls 2
timeout 250ms: streams stayed open 500ms; a slow unary call failed as Internal ("h2 protocol error: http2 error")
```

## 1. Two services, one layer stack, no adapter

```rust
let services = routes(backend).add_service(echo);
let stack = ServiceBuilder::new()
    .layer(CountLayer::new(counts))
    .layer(TimeoutLayer::new(TIMEOUT))
    .layer(ConcurrencyLimitLayer::new(2))
    .service(services);
```

That is all of it. `routes` returns a `tonic::service::Routes`, which has
`add_service`, and `Routes` is a `tower::Service<http::Request<B>>` for any
body `B`. Nothing in the layers names Redis or the toy; the gRPC method is the
request path. This compiled on the first attempt.

Evidence: the table above has Redis rows and a toy row from one `CountLayer`.

The answer to the spike's question for M4 is yes: the Redis interface is one
more `Routes` in an ordinary stack.

## 2. One stack value, four transports

`stack.clone()` is passed to `Server::builder().serve_with_incoming(stack, ..)`
three times with three listeners, and the original is handed to the clients
for the fourth. `examples/support/transport.rs` is generic over the service
and knows nothing about what it serves.

| Transport | Server side | Client side |
|---|---|---|
| TCP | `TcpListenerStream` | `Endpoint::connect` |
| Unix socket | `UnixListenerStream` | `connect_with_connector`, `UnixStream::connect` in a `service_fn` |
| In-memory pipe | a stream fed by an mpsc channel | `connect_with_connector`, `tokio::io::duplex` in a `service_fn` |
| Direct | none | `StringsClient::new(stack)` |

tonic already implements `Connected` for `TcpStream`, `UnixStream` and
`DuplexStream`, so none of the three needed a wrapper type. The client side
needs `hyper_util::rt::TokioIo` and a placeholder URI that the connector
ignores.

Evidence: `the_example_runs_over_every_transport` runs the identical scenario
over all four and the per-method counts are asserted equal on each.

## 3. Calling the tower service directly works

`StringsClient::new(stack)` type-checks and runs, because a generated client
is generic over `GrpcService<Body>`, which any
`Service<http::Request<Body>, Response = http::Response<B>>` satisfies. Unary
calls, server streams (`Scan`, `Subscribe`) and cancellation all behaved the
same as over HTTP/2. The response body was `CountedBody<tonic::body::Body>`,
not tonic's own body type, and the client accepted it.

What this path still does: protobuf encode and decode on both sides, gRPC
length-prefix framing, axum routing. What it skips: HTTP/2, hyper, any I/O,
and everything `tonic::transport::Server` adds (its `grpc-timeout` handling
and error recovery; see entry 7 and Track A's entry 1).

Bidirectional streaming (`Xreadgroup`) was not tried on this path.

## 4. A layer's view of a call ends at the response headers

`Service::call` resolves when the handler returns its `Response`, which for a
streaming RPC is before the first message. `CountLayer` sees `calls` and
`responses` through the future, and nothing else. To count messages, read the
final status, or notice a cancel, it wraps the response body
(`CountedBody`), which changes the stack's response type to
`Response<CountedBody<B>>`.

| What | Where a layer finds it |
|---|---|
| Method | request path |
| Call started / handler returned | the `call` future |
| Messages of a stream | DATA frames of the response body |
| Final status of a call that sent messages | `grpc-status` in the body's trailers |
| Final status of a call that failed before any message | `grpc-status` in the response headers (handled in `record_status`; no such call is made in the example, so this branch is not exercised) |
| Caller went away | the body is dropped before its trailers |

Evidence: the `Subscribe` row. `calls 3, responses 3` while the streams were
open is asserted mid-scenario, before any of them ended.

The stock layers tried here (`Timeout`, `ConcurrencyLimit`) do not wrap the
body, which is the cause of entries 5 and 6.

## 5. `ConcurrencyLimit` does not count open streams

With a limit of 2, three `Subscribe` streams were open at once, and a `Publish`
went through while they were. The permit is held by the response future and
returned when the headers are.

The limit does bind unary calls: six concurrent 40 ms toy calls ran two at a
time (`peak concurrent toy calls 2`, asserted on every transport).

Each open `Subscribe` holds a dedicated Redis connection (Track B, entry 14
predicted this; it is now checked). Limiting them needs a layer that holds
its permit in the response body, or a limit inside the handler. Neither was
built.

## 6. `Timeout` does not bound a stream, and fails with a non-gRPC error

With a 250 ms timeout the three streams were held open for 500 ms and then
delivered a message. A unary call that took 750 ms was cut off.

The cut-off call fails with `tower::timeout::error::Elapsed`, a boxed error,
not a `Status`. `CountLayer`, sitting outside, sees it as `errors 1` with no
response at all, so a metrics layer has two failure channels to watch: the
service error and `grpc-status`.

## 7. The same layer error is `INTERNAL` over HTTP/2 and `UNKNOWN` in-process

| Transport | Status the caller saw for the timed-out call |
|---|---|
| tcp, unix, duplex | `INTERNAL`, "h2 protocol error: http2 error" |
| direct | `UNKNOWN`, "request timed out" |

Behind a tonic server, an error that carries no `Status` is passed to hyper,
which resets the stream. Called directly, the client turns the boxed error
into a status itself. Neither is `DEADLINE_EXCEEDED`.

Evidence: asserted per transport in `the_example_runs_over_every_transport`.

A stock tower layer that can fail needs a small companion layer that turns
its error into a `Status` response before it is safe in front of gRPC.
tonic's own `Server::timeout` does this for timeouts but exists only on the
server builder, so it is not available on the direct path. The companion
layer was not built.

## 8. A timeout layer drops the handler mid-await

The toy service first counted in-flight calls with an increment before its
sleep and a decrement after. The second transport then reported a peak of 3
under a limit of 2: the timed-out call from the first transport had been
dropped during the sleep and never decremented. The fix is a guard that
decrements in `Drop` (`Running` in `toy.rs`).

The same applies to any handler mounted under a layer that can abandon a
call. For the Redis handlers the relevant case is a command already sent:
Track A's entry 2 shows redis-tower discards the late reply.

## 9. A cancelled stream is a dropped body, and arrives late over HTTP/2

Dropping the client's `Streaming` is the only cancel signal. The layer sees it
as `CountedBody` dropped before its trailers (`abandoned 3`). On the direct
path that happens inside the client's drop. Over HTTP/2 it happens when the
server processes the reset, so the example polls for up to 5 s for the count
to reach 3. How long it actually takes was not measured.

## 10. What a hand-written service costs

`toy.rs` is one method with no `.proto` and no build script: two structs
deriving `prost::Message`, a `NamedService` constant, and a
`Service<http::Request<B>>` impl that matches the path and calls
`tonic::server::Grpc::unary`. The handler for the method is a
`tower::service_fn` from `Request<SayRequest>` to
`Result<Response<SayReply>, Status>`: tonic has a blanket `UnaryService` impl
for exactly that shape. The client half is `tonic::client::Grpc::unary` with a
path and a codec.

So there are three places tower appears in one call: over the HTTP request,
over the decoded message inside tonic, and over the Redis command inside
redis-tower (`ExecutorService`). Layers written for one do not apply to
another.

## 11. `Infallible` inside `Routes`, anything outside

`Routes::add_service` requires `Error = Infallible`. A layer applied to one
service before mounting it must therefore not introduce an error type;
`Timeout` around a single service would not mount. A layer applied over the
whole `Routes` may fail with anything that converts to a boxed error. This is
read from the signatures in `tonic/src/service/router.rs` and
`transport/server/mod.rs`; mounting a fallible per-service layer was not
attempted.

The practical result: per-service policy (a limit on `PubSub` only, say) is
easiest as a path check inside a layer over everything.

## 12. `serve_with_incoming` ignores `tcp_nodelay`

tonic documents this on the method. `transport::tcp` sets `TCP_NODELAY` on
each accepted stream and on the client endpoint. The effect of leaving it off
was not measured.

## Not asked for, noticed

- `Routes` answers an unknown method itself with `UNIMPLEMENTED`; the toy
  service does the same for unknown methods under its own prefix.
- `SCAN` with `count_hint: 5` produced 5, 9, 12 and 15 frames on the four
  transports because each transport adds 25 keys to the same server before
  scanning. It is not a transport difference.

## M6: measurements

Same workload, same local `redis-server`, five paths. The harness is
`benches/transports.rs`; its header describes each path.

### Conditions

| Fact | Value |
|---|---|
| Machine | shared cloud container, 4 cores, Intel Xeon 2.30 GHz (model not reported further) |
| Redis | 7.0.15, started by the harness on port 6522, default configuration |
| Build | `cargo bench` (release profile), rustc 1.97.0 |
| Process layout | one process, one tokio runtime with 4 workers: gRPC servers, clients and measuring tasks share it, and `redis-server` competes for the same 4 cores |
| gRPC client | one `Channel` (one HTTP/2 connection) per path, stock tonic and hyper settings apart from `TCP_NODELAY` |
| Redis connection | one `MultiplexedClient` per path |
| Sequential | one call in flight, 3000 timed calls per run after 300 warm-up calls |
| Concurrent | 64 tasks, 300 calls each (19200 calls) per run |
| Values | 64 B and 16 KiB, 64 keys per size |
| Runs | 5 per invocation; path order rotates each run |

Commands, run from `grpc/`, one after another on an otherwise idle container:

```sh
cargo bench --bench transports                                        # invocation 1
cargo bench --bench transports                                        # invocation 2
cargo bench --bench transports -- --runs 3 --duplex-buffer 1048576    # invocation 3
```

### Headline: ratio to direct redis-tower

Each cell is the median of the per-run ratios, invocation 1 / invocation 2.
A latency ratio above 1 is slower; a throughput ratio below 1 is slower.

| Path | Workload | p50 latency x direct | Concurrent throughput x direct |
|---|---|---|---|
| service (in-process, no HTTP/2) | GET 64 B | 1.25 / 1.20 | 0.58 / 0.59 |
| | GET 16 KiB | 1.34 / 1.17 | 0.78 / 0.74 |
| | SET 64 B | 1.24 / 1.31 | 0.47 / 0.46 |
| | SET 16 KiB | 1.21 / 1.28 | 0.80 / 0.70 |
| duplex (in-process HTTP/2) | GET 64 B | 3.93 / 3.99 | 0.13 / 0.12 |
| | GET 16 KiB | 4.04 / 3.64 | 0.27 / 0.23 |
| | SET 64 B | 4.14 / 4.03 | 0.10 / 0.12 |
| | SET 16 KiB | 3.71 / 4.00 | 0.29 / 0.25 |
| unix | GET 64 B | 3.27 / 3.27 | 0.11 / 0.12 |
| | GET 16 KiB | 2.97 / 3.26 | 0.30 / 0.23 |
| | SET 64 B | 3.46 / 3.68 | 0.12 / 0.11 |
| | SET 16 KiB | 3.48 / 3.81 | 0.35 / 0.27 |
| tcp loopback | GET 64 B | 3.35 / 3.30 | 0.12 / 0.11 |
| | GET 16 KiB | 3.36 / 3.41 | 0.22 / 0.24 |
| | SET 64 B | 3.36 / 3.54 | 0.13 / 0.12 |
| | SET 16 KiB | 3.22 / 3.63 | 0.29 / 0.30 |

The per-run spread is wide: within one invocation a single path's p50 ratio
typically ranges over 0.5 to 1.0 (for example tcp, SET 16 KiB: 2.90 to 5.00),
and p99 ratios range further. The full tables below give min and max for
every cell.

### 13. In-process direct calls cost about 1.2x to 1.3x in latency

Sequential p50 through the `Routes` service was 1.17x to 1.34x direct
redis-tower across both invocations and all four workloads, which is roughly
4 to 12 µs on a 33 to 47 µs call. That is protobuf, gRPC framing and axum
routing with no HTTP/2.

Under 64 concurrent calls the same path reached 0.46x to 0.59x of direct
throughput with 64 B values and 0.70x to 0.80x with 16 KiB values.

### 14. An HTTP/2 hop costs about 3x to 4x in latency

Sequential p50 over tcp, unix or duplex was 2.97x to 4.14x direct: about
110 to 165 µs against 33 to 47 µs. Concurrent throughput was 0.10x to 0.13x
of direct with 64 B values and 0.22x to 0.35x with 16 KiB.

Reading, not measurement: the concurrent gap is larger than the sequential
one because redis-tower's auto-pipelining batches 64 concurrent direct calls
into few writes, while each gRPC call still pays its own per-request HTTP/2
and framing work, and in this layout the client, the server and Redis share
4 cores. A deployment with the client in another process, or with several
HTTP/2 connections, was not measured and could differ in either direction.

The throughput ratio is closer to 1 for 16 KiB values because direct
throughput itself drops by about 2.5x to 5x at that size while the gRPC
paths drop by about 1.5x to 2x.

### 15. The three HTTP/2 transports are not separable here; the pipe is not faster

tcp and unix medians differ by less than the per-run spread in every
workload. The in-memory pipe was not faster than either socket: at 64 B its
median p50 ratio was the highest of the three in all three invocations (3.89
to 4.14 against 3.27 to 3.78), though the per-run ranges overlap in some.
Raising the pipe from 64 KiB to 1 MiB (invocation 3) made no visible
difference: duplex p50 ratios of 3.89, 3.75, 3.89 and 4.00 across the four
workloads.

So "in-process" only pays when it removes HTTP/2 altogether (entry 13). An
in-memory pipe keeps all of HTTP/2's cost and saves nothing measurable over a
Unix socket on this machine.

### Full output, invocation 1

```text
cores: 4; tokio workers: 4; redis-server: 7.0.15; runs: 5; sequential calls per run: 3000; concurrent: 19200 calls at 64 in flight; duplex buffer: 65536 bytes
```

cells are `median (min to max)` over the runs; `x` columns are the per-run ratio to `direct` in the same run.

### GET 64 B

| Path | p50 µs | p50 x direct | p99 µs | p99 x direct | calls/s | calls/s x direct |
|---|---|---|---|---|---|---|
| direct | 34 (30 to 37) | 1.00 (1.00 to 1.00) | 52 (51 to 66) | 1.00 (1.00 to 1.00) | 242995 (201133 to 296020) | 1.00 (1.00 to 1.00) |
| service | 42 (40 to 43) | 1.25 (1.12 to 1.37) | 66 (64 to 68) | 1.26 (0.97 to 1.30) | 139561 (123438 to 170741) | 0.58 (0.54 to 0.61) |
| duplex | 135 (118 to 140) | 3.93 (3.66 to 4.16) | 234 (164 to 244) | 3.68 (3.13 to 4.49) | 32013 (23382 to 39098) | 0.13 (0.11 to 0.14) |
| unix | 109 (98 to 122) | 3.27 (2.85 to 3.63) | 200 (169 to 271) | 3.77 (2.91 to 5.16) | 31125 (21401 to 32722) | 0.11 (0.10 to 0.13) |
| tcp | 115 (101 to 133) | 3.35 (3.12 to 3.95) | 200 (160 to 268) | 3.24 (3.06 to 5.11) | 28798 (24928 to 37070) | 0.12 (0.09 to 0.13) |

### GET 16 KiB

| Path | p50 µs | p50 x direct | p99 µs | p99 x direct | calls/s | calls/s x direct |
|---|---|---|---|---|---|---|
| direct | 37 (34 to 46) | 1.00 (1.00 to 1.00) | 66 (54 to 95) | 1.00 (1.00 to 1.00) | 74286 (59887 to 100759) | 1.00 (1.00 to 1.00) |
| service | 49 (46 to 58) | 1.34 (1.24 to 1.43) | 75 (71 to 109) | 1.17 (1.15 to 1.40) | 63899 (46902 to 68739) | 0.78 (0.68 to 0.86) |
| duplex | 151 (146 to 157) | 4.04 (3.44 to 4.56) | 260 (219 to 297) | 3.69 (2.31 to 5.25) | 21433 (19349 to 21654) | 0.27 (0.21 to 0.32) |
| unix | 114 (110 to 121) | 2.97 (2.65 to 3.27) | 177 (173 to 263) | 2.86 (2.06 to 3.73) | 23393 (20776 to 25671) | 0.30 (0.22 to 0.39) |
| tcp | 125 (115 to 170) | 3.36 (3.04 to 3.72) | 218 (190 to 364) | 3.39 (2.56 to 5.15) | 18908 (15879 to 23652) | 0.22 (0.18 to 0.39) |

### SET 64 B

| Path | p50 µs | p50 x direct | p99 µs | p99 x direct | calls/s | calls/s x direct |
|---|---|---|---|---|---|---|
| direct | 33 (31 to 35) | 1.00 (1.00 to 1.00) | 55 (51 to 60) | 1.00 (1.00 to 1.00) | 265352 (215201 to 273224) | 1.00 (1.00 to 1.00) |
| service | 41 (39 to 43) | 1.24 (1.23 to 1.25) | 65 (62 to 75) | 1.20 (1.13 to 1.25) | 112938 (95708 to 135439) | 0.47 (0.41 to 0.50) |
| duplex | 130 (119 to 149) | 4.14 (3.62 to 4.48) | 208 (168 to 246) | 4.07 (3.04 to 4.78) | 27257 (21336 to 34333) | 0.10 (0.10 to 0.13) |
| unix | 111 (98 to 131) | 3.46 (2.96 to 3.79) | 205 (158 to 327) | 3.51 (2.87 to 5.61) | 31295 (22898 to 32920) | 0.12 (0.10 to 0.13) |
| tcp | 107 (99 to 116) | 3.36 (2.99 to 3.53) | 173 (152 to 218) | 3.40 (2.76 to 3.90) | 32703 (24887 to 35754) | 0.13 (0.12 to 0.13) |

### SET 16 KiB

| Path | p50 µs | p50 x direct | p99 µs | p99 x direct | calls/s | calls/s x direct |
|---|---|---|---|---|---|---|
| direct | 47 (36 to 50) | 1.00 (1.00 to 1.00) | 81 (57 to 89) | 1.00 (1.00 to 1.00) | 52421 (48639 to 57810) | 1.00 (1.00 to 1.00) |
| service | 52 (44 to 60) | 1.21 (0.94 to 1.41) | 90 (67 to 115) | 1.17 (0.83 to 1.60) | 41161 (38704 to 55220) | 0.80 (0.70 to 1.12) |
| duplex | 166 (147 to 185) | 3.71 (3.21 to 4.67) | 271 (216 to 333) | 3.72 (2.73 to 4.80) | 15968 (13630 to 18854) | 0.29 (0.25 to 0.38) |
| unix | 153 (129 to 163) | 3.48 (2.71 to 4.30) | 255 (211 to 360) | 4.33 (2.37 to 4.50) | 17222 (14448 to 20991) | 0.35 (0.26 to 0.43) |
| tcp | 161 (136 to 178) | 3.22 (2.90 to 5.00) | 345 (252 to 401) | 4.13 (3.22 to 6.10) | 15872 (14015 to 16251) | 0.29 (0.28 to 0.31) |

Invocations 2 and 3 produced the same shape; their medians are the second
number in the headline table and the figures quoted in entry 15. Their full
tables are in the pull request description.

## Requests for lead-owned files

| File | Request |
|---|---|
| `PLAN.md` | Mark M4 and M6 done. The "Running" section could list `cargo run --example stack` and `cargo bench --bench transports`. |
| `tests/common/mod.rs` | None needed. The example and benchmark start their own `redis-server` on ports 6521 and 6522 so they do not collide with 6520. |
| `src/` | None. Everything needed was already public. |

## Not done

- A layer that converts tower errors to gRPC statuses (entry 7).
- A stream-aware concurrency limit (entry 5).
- Bidirectional streaming on the direct path.
- Any measurement of streaming RPCs, of more than one HTTP/2 connection, or
  with client and server in separate processes.
