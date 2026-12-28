# Findings: track A (M1, M3)

| # | Finding | Kind |
|---|---|---|
| 1 | tonic reports an expired deadline as `CANCELLED` | tonic |
| 2 | A missed deadline does not corrupt the shared connection | worked as hoped |
| 3 | No ascending `ZRANGE ... WITHSCORES` in redis-tower-commands | redis-tower gap |
| 4 | Validation moves to the front | contract |
| 5 | `EVAL` is typed only as far as the connection's protocol | Redis semantics |
| 6 | TTL rounding is a decision the interface had to make | contract |
| 7 | WATCH became conditions on `Exec`, not a session | design choice |
| 8 | The WATCH inside the handler is what makes conditions correct | measured |
| 9 | A conditional batch needs a connection nothing else uses | redis-tower gap |
| 10 | A batch reuses the unary conversions: the `Rpc` trait | worked as hoped |
| 11 | A batch reply is a `oneof` per command | contract |
| 12 | Atomic is not all-or-nothing, and one status cannot say both | Redis semantics |
| 13 | `DEADLINE_EXCEEDED` on `Exec` does not mean it did not run | measured |
| 14 | `EXECABORT` is not gRPC's `ABORTED` | contract |

## 1. tonic reports an expired deadline as CANCELLED

tonic's server wraps every service in its own `GrpcTimeout`, which reads
`grpc-timeout` and, on expiry, answers `Status::cancelled("Timeout expired")`
(tonic 0.14.11, `transport/service/grpc_timeout.rs` and `status.rs`). gRPC
clients built on grpc-core report the same event as `DEADLINE_EXCEEDED`.

The handlers also pass the deadline to redis-tower, which reports
`DEADLINE_EXCEEDED` with reason `COMMAND_TIMEOUT`. Behind a tonic server both
timers are set to the same instant and either can win, so
`tests/deadline.rs` accepts both codes on that path. Mounted in-process there
is no `GrpcTimeout`, `Call::of` is the only reader of the header, and the code
is always `DEADLINE_EXCEEDED`.

Passing the deadline down is still worth it behind tonic: redis-tower stops
waiting for queue capacity and will not retry past it.

## 2. A missed deadline does not corrupt the shared connection

The riskiest property of a multiplexing gateway: a command abandoned at its
deadline is already on the wire, and its reply arrives later. `tests/deadline.rs`
pauses a real server with `CLIENT PAUSE`, lets a `Get` time out, waits for the
pause to end, and checks that the next `Get` of a different key returns that
key's value. redis-tower discards the late reply; no caller receives another
caller's data.

## 3. redis-tower-commands has no ascending `ZRANGE ... WITHSCORES`

`ZRevRangeWithScores` exists; `ZRangeWithScores` does not. The adapter defines
the command itself through the public `Command` trait. The reply parser it
needs (`parse_member_score_pairs`, flat under RESP2 and nested under RESP3) is
private to redis-tower-commands, so the local command borrows it by delegating
`parse_response` to `ZRevRangeWithScores`.

Needed in redis-tower, not made here: a `ZRangeWithScores` command, or a
public pair parser.

## 4. Validation moves to the front

Redis reports an empty `MGET` and a non-positive expiry under the catch-all
`ERR`, which maps to `UNKNOWN`. The handlers reject both first, as
`INVALID_ARGUMENT`. A typed interface can give arity and range errors a real
status code only by checking them itself; Redis will not classify them.

proto3 enums are open: any integer arrives in a `SetCondition` field, so the
handler must reject values it does not know.

## 5. EVAL is typed as far as the connection's protocol allows

With the RESP3 connection redis-tower negotiates by default, a script that
calls `redis.setresp(3)` returns doubles, booleans, maps and sets, and each
arrives as its own `Value` kind. On a RESP2 connection Redis flattens those to
strings, integers and arrays before they leave the server, and nothing at this
layer can recover them. The dynamic reply is only as typed as the wire.

An error a script returns as its whole reply fails the call, with the script's
own first word as the `ErrorInfo` reason. An error nested inside a reply is
delivered as an `ErrorValue` alongside the other elements.

## 6. TTL rounding is a decision the interface had to make

`SetRequest.ttl` is a `google.protobuf.Duration`, which has nanosecond
resolution; Redis has milliseconds. A fraction of a millisecond rounds up, so
a key never expires earlier than asked. Truncation would have turned a
sub-millisecond TTL into zero, which Redis rejects.

## 7. WATCH became conditions on `Exec`, not a session

WATCH is state on one Redis connection, and it only means something between
a read and an EXEC on that connection. A gRPC call has no connection: two
calls from one client can reach Redis over different connections.

The two ways out were a bidirectional "session" stream that pins a
connection (watch, read, read, exec), or a unary `Exec` that carries what the
caller read as `conditions`. The spike took the second:

```proto
message ExecRequest   { repeated ExecCommand commands = 1; repeated ExecCondition conditions = 2; }
message ExecCondition { bytes key = 1; optional bytes value = 2; }  // "Get(key) still returns this"
```

Why:

- The classic WATCH mistake is reading before watching. A condition is the
  read, so there is no order to get wrong.
- One unary call. It is stateless between calls, so it passes through any
  proxy or balancer, and a caller that disappears leaves nothing behind. A
  session would hold a Redis connection and a watch for as long as its stream
  stayed open.
- The caller reads with the ordinary `Strings.Get`. Nothing new to learn.

What it costs:

- Conditions exist only for string keys. A condition on a hash or a sorted
  set needs something comparable to send back: a version field, or a digest.
  Not built.
- The value travels twice, once as the read and once as the condition. A
  digest would fix that. Redis 8.4 has server-side forms of this for one key
  (`DELEX key IFEQ value | IFDEQ digest`; redis-tower-commands has `DelEx`
  with those options). Not exercised here: the test server is 7.0.15.
- It is not exactly WATCH. WATCH refuses if the key was touched at all. A
  condition holds if the value is equal again by the time of the call, so a
  change and a change back between the caller's read and its `Exec` passes.
  Inside the call WATCH is in force, so a write during the commit refuses
  even when it stores the same value.

A failed condition is `ABORTED` with reason `CONDITION_FAILED`. gRPC reserves
`ABORTED` for exactly this: the caller should restart its read-modify-write.
`SET ... NX` not being applied is different, and stays an ordinary reply with
`applied = false`: there the caller asked a question and got its answer.

## 8. The WATCH inside the handler is what makes conditions correct

Comparing and then running MULTI is not enough: another caller can write
between the two. The handler sends WATCH and the reads in one round trip,
compares, then runs EXEC on the same connection.

`concurrent_increments_lose_no_update` in `tests/transactions.rs` has 8
callers each add one to a counter 25 times: read with `Get`, write back with
a condition, start over when refused.

| Handler | Final count, three runs | Refused attempts |
|---|---|---|
| As committed | 200, 200, 200 | 215, 209, 167 |
| WATCH cancelled before EXEC (scratch change, not kept) | 138, 149, 135 | not recorded |

```sh
cargo test --test transactions concurrent_increments -- --nocapture
```

The second row is the same test with one line added before EXEC,
`connection.execute(Unwatch::new())`. It fails every time, so the test does
depend on the WATCH.

## 9. A conditional batch needs a connection nothing else uses

redis-tower is clear about this: `MultiplexedClient`, `RedisClient` and
`Arc<Mutex<_>>` set `SUPPORTS_TRANSACTION_RETRY = false`, and its
`ConnectionPool` documents that it "cannot preserve connection-local state
across calls". So a conditional `Exec` opens a `RedisConnection` of its own
through `Backend::connection`: a TCP connect and a handshake per call. The
cost was not measured.

Needed in redis-tower, not made here: a pool that lends out a connection
exclusively for a WATCH window and takes it back afterwards.

A plain batch has no such need. `MultiplexedClient` hands MULTI, the commands
and EXEC to its worker as one exchange, and
`plain_batches_on_the_shared_connection_do_not_interleave` runs 64 concurrent
batches on one key, each reading back its own write.

Seen while reading, not measured: on a single `RedisConnection`,
`execute_transaction` waits for `QUEUED` after every command
(`crates/redis-tower-core/src/connection.rs`, from line 1349), so a batch of
N commands is N + 2 round trips there, where the multiplexed client sends it
as one pipeline.

## 10. A batch reuses the unary conversions: the `Rpc` trait

Every unary handler was the same three moves. Two of them are pure, and they
are now a trait implemented on the request message:

```rust
pub(crate) trait Rpc: Sized {
    type Command: Command;
    type Response;
    fn command(self) -> Result<Self::Command, Status>;               // validate, build
    fn response(reply: Reply<Self>) -> Result<Self::Response, Status>; // shape
}
```

A unary handler is `run(&self.backend, request).await`. `Exec` queues
`command()` inside MULTI and applies `response()` to that command's slot, so
a batch and a unary call cannot disagree about a request or a reply.

redis-tower's `Transaction::push` erases each command's type and
`PipelineResults::take::<T>` gets it back by downcast, where a wrong `T` is a
runtime `TypeMismatch`. The trait supplies `T` from the request type, so the
handler never names it.

This is also the shape a generator would emit for M7: one `impl Rpc` per
command.

## 11. A batch reply is a `oneof` per command

The type of reply N is decided by command N. proto3 cannot say that, so
`ExecReply` is a `oneof` over the response messages, mirroring `ExecCommand`
member for member, plus `error`. It is the one unary reply in the contract
that is not a single type, against the "one reply type" rule. The caller has
to match on the case even though it knows what it sent.

proto3 also drops a `oneof` member the server does not know. A command kind
added to the contract later arrives at an older server as an unset command,
which the handler refuses as `UNKNOWN_COMMAND` instead of skipping it: a
skipped command would shift every reply after it.

## 12. Atomic is not all-or-nothing, and one status cannot say both

A command that fails when it runs does not undo the others. That is Redis's
rule, and the call's status is `OK` because the transaction did commit. The
failure sits in place in `replies` as an `ErrorValue`
(`a_command_that_fails_is_reported_in_place_and_the_rest_still_run`).

The avoidable half is closed: the whole request is validated before MULTI,
and one malformed command is `INVALID_ARGUMENT` naming its index, with none
of the batch run (`one_malformed_command_stops_the_whole_batch_before_it_starts`).

## 13. `DEADLINE_EXCEEDED` on `Exec` does not mean it did not run

`tests/transactions_deadline.rs` pauses the server with `CLIENT PAUSE`, sends
a plain batch with a 60 ms deadline, and gets `DEADLINE_EXCEEDED`. When the
pause ends the key holds the batch's value: it was already on the wire, and
the deadline ended the wait, not the batch. Passed 5 runs of 5.

A conditional batch that was still in its read phase had not sent MULTI, and
dropping its connection is the end of it. That is the case the test covers.
One that had reached EXEC would be in the same position as the plain batch.
Not tested.

The same must hold for a single unary write. Also not tested.

After the abandoned batch, the next one on the shared connection got its own
replies.

## 14. `EXECABORT` is not gRPC's `ABORTED`

The M0 error table mapped `EXECABORT` to `ABORTED` by its name. They mean
different things. gRPC's `ABORTED` tells the caller to restart a
read-modify-write. `EXECABORT` means Redis refused a command while queueing
it (out of memory, a read-only replica, a malformed command), which reading
again will not fix. The lead's table now maps it to `FAILED_PRECONDITION`,
and `ABORTED` is left to `CONDITION_FAILED`.

Seen while reading, not tested, because typed commands make a queue-time
refusal hard to provoke: the two executors report it differently. A single
`RedisConnection` returns the refused command's own error and sends DISCARD.
`MultiplexedClient` looks only at EXEC's reply, so the caller gets
`EXECABORT` and the cause is lost.

## Needed elsewhere, not made here

| Where | What | From |
|---|---|---|
| redis-tower-commands | `ZRangeWithScores`, or a public member-score pair parser | 3 |
| redis-tower | A pool that lends a connection exclusively for a WATCH window | 9 |
| redis-tower | `MultiplexedClient::execute_transaction` to surface the queue-time error behind an `EXECABORT` | 14 |
| redis-tower-commands | `SET ... IFEQ / IFDEQ` on the `Set` builder, for a one-key condition without WATCH on Redis 8.4+ | 7 |
