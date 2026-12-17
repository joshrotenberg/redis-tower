# Findings: track A (M1)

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
