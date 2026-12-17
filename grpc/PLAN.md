# redis-tower-grpc: spike plan

A hackathon spike. It asks one question: what does Redis look like behind a
typed gRPC interface that is part of an ordinary tonic/tower stack?

```text
your tonic server            Service<http::Request>: auth, tracing, limits
  └─ redistower.v1 services  this crate
       └─ redis-tower        RedisExecutor: cache, retry, breaker, cluster
            └─ resp-rs
```

Four things are being tested:

1. **Typed requests and replies.** Every RPC has exactly one reply type.
2. **One interface everywhere.** Clients are stock generated stubs.
3. **Streaming.** SCAN, pub/sub and consumer groups as gRPC streams that are
   hard to use wrongly.
4. **Proxying.** One set of services, mountable in-process, as a sidecar, or
   server-side.

This directory is a standalone Cargo workspace, like `fuzz/` and
`release-tests/`. Nothing outside `grpc/` changes, and none of the root
workspace's gates see it.

## Milestones

| # | Milestone | Done when | Track | State |
|---|---|---|---|---|
| M0 | Contract and skeleton | A tonic `Get` round trip passes against a real `redis-server` | Lead | Done |
| M1 | Unary: `Set`, `Mget`, `Hgetall`, `Zrange`, `ZrangeWithScores`, `Eval`; an end-to-end deadline test | Tests pass, including a wrong-type error and an exceeded deadline | A | Open |
| M2 | Streams: `Scan`, `Subscribe`, `Xreadgroup` with acks | Cancelling a client stream unsubscribes; the pending count returns to zero after acks | B | Open |
| M3 | Sessions: MULTI/EXEC batch, and a decision on WATCH | A conflicting write aborts the transaction and the caller sees `ABORTED` | A | Open |
| M4 | Stack demo: mounted beside a toy service under a stock tower layer; Unix socket listener; in-process transport | The example runs | D | Open |
| M5 | Clients: stock Python and Go stubs running the same scenario | Both pass against the sidecar | C | Open |
| M6 | Measure: direct redis-tower against gRPC over TCP, Unix socket and in-process | A table of numbers with the command lines that produced them | D | Open |
| M7 | Stretch: generate protos for one command group and diff against the hand-written ones | Diff reviewed | none | Open |
| M8 | Stretch: a RESP listener in front of the same stack | A stock Redis client connects through it | none | Open |

M0, M1, M2 and M5 are the demo. M6 if time allows.

## Tracks

After M0, tracks run concurrently. Each owns the paths listed and edits no
others.

| Track | Milestones | Owns |
|---|---|---|
| A | M1, M3 | `src/unary/`, `src/session/`, `tests/` files it adds, `proto/redistower/v1/{strings,hashes,sorted_sets,scripting,transactions}.proto` |
| B | M2 | `src/streams/`, `tests/` files it adds, `proto/redistower/v1/{keys,pubsub,streams}.proto` |
| C | M5 | `clients/` |
| D | M4, M6 | `examples/`, `benches/` |
| Lead | M0, integration | `PLAN.md`, `Cargo.toml`, `build.rs`, `src/{lib,backend,call,error}.rs`, `tests/common/`, `proto/redistower/v1/common.proto` |

A track that needs a change to a lead-owned file asks for it in its pull
request description instead of making it. The exception is `Cargo.toml`: a
track may add the dependencies it needs.

Extension points, so tracks do not collide:

- `build.rs` compiles every `.proto` in `proto/redistower/v1/`. Add a file; do
  not edit the script.
- Each of `src/unary/`, `src/streams/` and `src/session/` has a `register`
  function that adds its services to the router. Add a service there.
- A service that is defined in a proto but has no implementation is not
  registered, and the server answers `UNIMPLEMENTED` for it.

## Running

```sh
cd grpc
cargo test                                # starts redis-server on port 6520
cargo fmt --check
cargo clippy --all-targets -- -D warnings

REDIS_URL=redis://127.0.0.1:6379 GRPC_LISTEN=127.0.0.1:50051 \
    cargo run --bin redis-tower-grpc      # the sidecar
```

Tests need `redis-server` and `redis-cli` on `PATH`. Set `REDIS_URL` to use an
existing server instead. The test server is left running between test
binaries and replaced on the next run, the same way the root workspace's
tests behave.

## Working rules

1. **Contract.** The protos and the conventions below are shared. Tracks add
   files; only the lead changes `common.proto` or a convention.
2. **Isolation.** One track, one set of paths, one branch, one draft pull
   request into `grpc-spike`. Never into `main`.
3. **Additive only.** Nothing outside `grpc/` changes. A change that is needed
   in redis-tower or resp-rs is written down in findings, not made.
4. **Real tests.** Every RPC is tested against a real `redis-server`. No
   mocks. A milestone is done when its command runs green.
5. **Findings are the product.** Each track keeps `findings/<track>.md`: every
   place the command set resisted typing, or tower resisted streaming, or a
   generated client surprised. One short entry each, with evidence.
6. **Timebox.** A command that fights for 30 minutes goes through the dynamic
   `Value` escape hatch, gets a findings entry, and the track moves on.
7. **Scope.** The nine commands of the slice, plus what a test needs to set up
   its data. No generator before M7.
8. **Numbers.** Measured, with the command line recorded, or labelled as not
   measured.
9. **Repo conventions.** Conventional commit subjects (`feat(grpc): ...`).
   This repository's pull request template rules out AI signatures, so no
   `Co-Authored-By`, session link or "Generated with" line in a commit or a
   pull request body, whatever a tool's default is.

## Conventions

| Topic | Rule |
|---|---|
| Package | `redistower.v1`. Not `redis.v1`: see `findings/lead.md`. |
| Services | One per Redis command group, matching the `redis-tower-commands` modules: `Strings`, `Hashes`, `SortedSets`, `Scripting`, `Keys`, `PubSub`, `Streams`, `Transactions`. |
| RPC names | One Redis token is one word: `MGET` is `Mget`, `HGETALL` is `Hgetall`. A token separator in Redis is a word boundary: `CLIENT LIST` is `ClientList`. |
| Messages | Each RPC has its own `<Rpc>Request` and `<Rpc>Response`. |
| One reply type | An option that changes the reply shape becomes a separate RPC: `Zrange` and `ZrangeWithScores`. No `oneof` replies. |
| Keys and values | `bytes`. Never `string`. |
| Absence | `optional` for a value that may be missing. A nil that means "condition not met" is a `bool`. |
| Durations | `google.protobuf.Duration`, not a number with a unit in the field name. |
| Field names | Not a keyword in a common target language: `pattern`, not `match`; `type_filter`, not `type`. |
| Dynamic replies | `Value`, only when the shape cannot be fixed statically. |
| Errors | A gRPC status code plus a `google.rpc.ErrorInfo` detail. `domain` is `redis` when the server raised it and `reason` is the error's first word; `domain` is `redis-tower` for a condition raised on this side. The table is in `src/error.rs`. |
| Deadlines | Read `grpc-timeout` through `Call::of` and run commands through `Backend::run`, which carries the deadline to redis-tower. |
| Streams | Ephemeral (`PubSubMessage`) and durable (`StreamEntry`) are different types. A subscription confirms it is active before delivering. |

## Decisions

| # | Decision | Why |
|---|---|---|
| D1 | Standalone workspace under `grpc/` | Zero diff outside the directory; follows `fuzz/` and `release-tests/`. |
| D2 | Handlers are generic over `RedisExecutor`, not `tower::Service<Cmd>` | It is the bound redis-tower already uses for "any command"; `ExecutorService` bridges back to Tower where a layer is wanted. |
| D3 | Package `redistower.v1` | `redis.v1` cannot be imported in Python when redis-py is installed. |
| D4 | One Redis token is one word in RPC names | The only rule a generator can apply without a word-boundary table. |
| D5 | Vendored `protoc` | The crate builds on a machine without a protobuf compiler. |
