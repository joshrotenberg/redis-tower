# Findings: the RESP listener (M8, stretch)

`src/resp/` accepts RESP2 connections and serves them from the typed
services. Evidence is a test in `tests/resp.rs` unless it says otherwise.
Redis 7.0.15, `redis-cli` 7.0.15.

| # | Finding | Kind |
|---|---|---|
| 1 | For the commands of the slice, `redis-cli` cannot tell the listener from Redis | measured |
| 2 | An error line survives the round trip because the status message is the whole line | worked as hoped |
| 3 | A layer sees RESP traffic as typed methods | worked as hoped |
| 4 | WATCH, MULTI and EXEC work from a RESP client with no connection held | worked as hoped |
| 5 | Commands inside a MULTI are invisible to a layer that looks at the path | tower |
| 6 | The option that changes a reply type picks the RPC while parsing | contract |
| 7 | The listener carries 7 of 240 commands | scope |
| 8 | Validation the handlers do had to be written a second time | contract |
| 9 | Not built, not measured | scope |

## 1. `redis-cli` cannot tell the listener from Redis

`redis_cli_cannot_tell_the_listener_from_redis` feeds one 29-command script
to `redis-cli` twice, once at the listener and once at the Redis server
behind it, and requires the two outputs to be identical. The script covers
`SET` with `NX`, `XX`, `EX` and `PX`; `GET` of a present and a missing key;
`MGET` with a hole; `HGETALL`; `ZRANGE` with and without `WITHSCORES`,
including an infinite score; `EVAL` returning a nested array, a `false` and a
status; four error replies; and a `MULTI` whose third command fails in place.

It passed on its first run and on three more.

What this does not show: it compares what `redis-cli` prints, in RESP2 only,
for these commands only.

## 2. An error line survives the round trip

`to_status` (M0) puts Redis's whole error line in the status message and its
first word in `ErrorInfo.reason`. The listener writes the message back when
the domain is `redis`, so `WRONGTYPE Operation against a key holding the
wrong kind of value` comes out exactly as Redis sent it. Had the adapter
reworded messages, a RESP client would see different text.

## 3. A layer sees RESP traffic as typed methods

`resp::serve` takes any service a generated gRPC client can call. The test
wraps `routes(backend)` in a recording service and gets:

| RESP command | What the layer saw |
|---|---|
| `PING` | nothing; answered by the listener |
| `SET k 1` | `/redistower.v1.Strings/Set` |
| `GET k` | `/redistower.v1.Strings/Get` |
| `ZRANGE k 0 -1 WITHSCORES` | `/redistower.v1.SortedSets/ZrangeWithScores` |
| `MULTI`, `GET k`, `EXEC` | `/redistower.v1.Transactions/Exec`, once |

A limit, a metric or an authorization rule written once per gRPC method
therefore applies to a client that only speaks RESP. In the sidecar
(`RESP_LISTEN`) the listener calls the same `Routes` value in-process, with
no HTTP/2 hop.

## 4. WATCH, MULTI and EXEC with no connection held

The listener keeps the transaction on its own side. MULTI starts a queue of
typed commands, each answered `QUEUED`. EXEC sends them as one
`Transactions.Exec`. WATCH is a `Strings.Get`, whose reply becomes a
condition on that `Exec`; `ABORTED` with `CONDITION_FAILED` becomes the nil
reply a Redis client expects.

`watch_multi_exec_refuses_after_a_conflicting_write` runs WATCH, GET, MULTI,
SET, EXEC three times on one connection: undisturbed (commits), with a write
from another client after the WATCH (nil, and the write is not applied), and
after that with no WATCH (commits).

It is weaker than Redis's WATCH in the ways `findings/track-a.md` entry 7
lists: string keys only (a WATCH on any other type is refused by name), and
a value that changes and changes back between WATCH and EXEC passes. The
watched value also sits in the listener's memory and travels back to the
server as the condition.

## 5. Commands inside a MULTI are invisible to a path-based layer

From the table in 3: a queued `GET` never appears as `/Strings/Get`. A layer
that decides by path sees one `/Transactions/Exec`. A rule such as "this
caller may not `SET`" has to read the `ExecRequest` to hold inside a
transaction. The same is true for a gRPC caller of `Exec`; RESP clients just
reach it more often.

## 6. The option that changes a reply type picks the RPC while parsing

`ZRANGE ... WITHSCORES` is a different RPC from `ZRANGE`, by the "one reply
type" rule. Going from RESP back to the contract, that turns into a decision
made while parsing the command, before any call. The reply shaper then needs
only the reply's own type; it never has to remember what was asked.

## 7. The listener carries 7 of 240 commands

`COMMAND COUNT` on the test server is 240. The contract has `GET`, `SET`,
`MGET`, `HGETALL`, `ZRANGE`, `EVAL` and the transaction commands for RESP
clients, plus what a client sends while connecting (`PING`, `HELLO`,
`CLIENT`, `COMMAND`, `SELECT 0`, `QUIT`). Everything else is refused by
name: `ERR unknown command 'LPUSH': it is not part of redistower.v1`. So are
options the contract lacks, such as `SET ... KEEPTTL` and `ZRANGE ... REV`.

A typed proxy is only as wide as its contract. That is the case for the
generator (M7).

## 8. Validation the handlers do had to be written a second time

Redis's own messages for a non-positive expiry, a non-integer argument and a
wrong argument count are produced by the listener's parser, because the
contract reports those as `INVALID_ARGUMENT` with its own wording and a RESP
client expects Redis's. Three messages here; with more commands it would be
a table that has to track Redis.

## 9. Not built, not measured

| What | Why it matters |
|---|---|
| RESP3 (`HELLO 3` is refused) | The contract's doubles, booleans and maps are flattened back to RESP2 |
| Pub/sub, `SCAN`, `XREADGROUP` | They would map to the streaming RPCs; not attempted |
| `AUTH`, `SELECT` other than 0 | Would map to call metadata and to a backend per database |
| Concurrency on one connection | Commands are answered one at a time, in order; a pipelining client works but gains nothing |
| Cost | No measurement of the listener was made |
| Other clients | Only `redis-cli` and raw RESP were used. redis-py and the others were not tried |
