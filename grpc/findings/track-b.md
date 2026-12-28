# Findings: Track B (M2, streaming)

Each entry is something streaming taught the spike. "Evidence" names the
code or test that shows it. Numbers are from this container (Redis 7.0.15,
tonic 0.14.11) and are marked as measured where they were.

## Summary

| # | Finding | Kind |
|---|---|---|
| 1 | None of the three redis-tower stream helpers could be the response stream | redis-tower gap |
| 2 | `StreamConsumer` with `auto_ack: false` redelivers the same pending page forever | redis-tower bug |
| 3 | Pub/sub has no backpressure; the handler ends a slow subscriber with a status | Redis semantics |
| 4 | A message-count buffer limit is looser than it reads, because HTTP/2 buffers first | tonic / HTTP/2 |
| 5 | `Subscribed` is truthful only because redis-tower waits for confirmations | worked as hoped |
| 6 | Cancel is a dropped stream; every cleanup hangs off `Drop` or `Sender::closed` | tonic |
| 7 | A cancelled consumer can still be handed entries it never sees | Redis semantics |
| 8 | Acks need an answer, so the reply is a `oneof`, against the one-reply-type rule | contract |
| 9 | Bidirectional setup has to read the first message inside the handler | tonic |
| 10 | "Reads again only when the caller has taken the last batch" is only approximately true | tonic / HTTP/2 |
| 11 | The SCAN cursor stays on the server | design choice |
| 12 | Streaming calls and the deadline plumbing do not meet | lead-owned API |
| 13 | `Backend::url` is a standalone-only answer | lead-owned API |
| 14 | tower layers see a streaming call as one request | tower |

## 1. The redis-tower stream helpers did not fit a tonic handler

`src/streams/mod.rs` started with the note that each handler would be "mostly
a `map` from one item type to the other". None was.

| Helper | Why it could not be the response stream | What the handler does |
|---|---|---|
| `ScanStream::scan` | Takes `&mut RedisConnection`, so the stream borrows and is not `'static`; not generic over `RedisExecutor`; no `TYPE` filter and no "no pattern" form | Runs the `Scan` command through `Backend::run` in `stream::try_unfold` |
| `PubSubConnection` as a `Stream` | Usable, but mapping it directly hands slow-subscriber handling to Redis (entry 3) | A pump task between the connection and a bounded buffer |
| `StreamConsumer::into_stream` | Entry 2; also creates the group by default and offers no place to hang acks | Raw `XReadGroup` and `XAck` |

What did fit without friction: `BinaryPubSubConnection` (byte channel names
match the `bytes` convention), the `Scan`, `XAdd`, `XAck`, `XReadGroup` and
`Publish` builders, and `RedisConnection::connect_url`.

A `ScanStream` that took any `RedisExecutor` by value would have made
`Keys.Scan` the three-line `map` the plan expected.

## 2. `StreamConsumer` with `auto_ack: false` never leaves its pending drain

`crates/redis-tower/src/consumer.rs` drains pending history with

```rust
loop {
    let cmd = build_xreadgroup(&group, &consumer, &streams, "0", config.batch_size, None);
    ...
    if !got_any { break; }
}
```

Every pass reads from ID `0`. With `auto_ack: false` nothing acknowledges
between passes, so the same page comes back each time and the loop does not
end until the application's own acks empty the pending list.

Evidence (measured, scratch test not kept in the tree): one entry delivered
and left unacknowledged, then a second `StreamConsumer` with the same
consumer name and `auto_ack: false`. The stream yielded that one entry 1000
times in a row, at which point the test stopped counting.

The fix is to page by ID, which is what `Consumer::deliver` in
`src/streams/xstreams.rs` does: start at `0` and continue from the last ID
seen. `XReadGroup::with_id` sets one ID for all streams, so the handler
drains one stream at a time.

This is the manual-ack configuration the `StreamConsumer` docs recommend
for at-least-once processing, so the bug sits on the recommended path.

## 3. Pub/sub: what happens to a slow subscriber

Redis pushes to a subscriber whether or not it reads. Something has to give
when the gRPC caller is slower than the publisher. The options were:

| Policy | Result for the caller |
|---|---|
| Stop reading from Redis when the caller stalls | Redis buffers, then closes the connection at `client-output-buffer-limit pubsub` (default 32 MB hard). The caller sees a disconnect with no reason. |
| Drop messages and keep going | A stream with a hole and no sign of it. |
| **Bounded buffer, end the call on overflow** (chosen) | Every message up to the overflow, in order, then `RESOURCE_EXHAUSTED` with reason `SLOW_SUBSCRIBER`. |

The rule the caller can rely on: everything between `Subscribed` and the end
of the stream was delivered, with no gap. Loss only ever happens at the end,
and it is always announced. The Redis connection is closed before the status
is sent, so the publisher's receiver count drops at the same moment.

`SubscribeRequest.buffer_limit` sets the buffer (default 1024, clamped to
1..=65536).

This cannot be made lossless. It is at-most-once delivery, and the contract
says so; a caller that needs every message needs a stream (`Xreadgroup`),
which is why `PubSubMessage` and `StreamEntry` are different types.

Evidence: `a_slow_subscriber_is_ended_with_resource_exhausted_and_no_gap` in
`tests/pubsub.rs`.

## 4. The buffer limit counts messages, but HTTP/2 buffers bytes first

The pump's buffer is not the only buffer. tonic hands messages to hyper, and
HTTP/2 flow control lets a window's worth sit in transit before the server
side stalls at all.

Measured, `buffer_limit = 4`, 256 KiB payloads, tonic client with default
windows, three runs: the subscriber received **13** messages before the
status, every run. About 9 (2.3 MB) were in HTTP/2 windows and 4 in the
buffer.

So `buffer_limit` is "messages held beyond what the transport already
accepted", and the real tolerance depends on payload size and the client's
window settings. A byte-based limit would be more honest but needs the same
caveat. The contract comment in `pubsub.proto` describes the behaviour, not
a precise count.

## 5. `Subscribed` first, and true

`NamedPubSubConnection::subscribe_bytes` returns only after Redis has
confirmed each name. The handler awaits it before building the response, so
`Subscribed` is on the wire only when the subscription is active.

Evidence: `a_message_published_after_subscribed_arrives` publishes
immediately after reading `Subscribed`, with no sleep, and asserts that
`Publish` reports one receiver.

Not covered: redis-tower can resubscribe after a reconnect
(`reconnect_with`). The handler does not use it. A lost connection ends the
call with `UNAVAILABLE`, because a silent resubscribe would hide the gap
that entry 3 promises not to hide.

## 6. Cancellation in tonic is a dropped stream

There is no cancel callback. When the client goes away tonic drops the
response stream, and that is the whole signal. It arrived promptly in every
test.

| RPC | How the handler notices | What undoes the Redis side |
|---|---|---|
| `Scan` | The `try_unfold` state is dropped between two commands | Nothing to undo; the shared executor holds no per-scan state |
| `Subscribe` | The pump selects on `Sender::closed()` | Dropping the connection closes the socket; Redis removes the subscriptions |
| `Xreadgroup` | `outbound.closed()`, or the request stream returning an error | Dropping the read future drops the connection mid-`BLOCK` |

Evidence: `cancelling_the_call_unsubscribes_on_the_redis_side` watches
`PUBSUB NUMSUB` go from 1 to 0 through a direct Redis connection.

A handler that spawns a task and forgets to watch `closed()` leaks a Redis
connection until the next message arrives, which for a quiet channel is
never. Nothing in tonic or tower points this out.

There is no orderly `UNSUBSCRIBE`. Closing the socket is the only mechanism,
so "unsubscribed" is when Redis processes the close, slightly after the
client's cancel. The test polls for it.

## 7. A cancelled consumer can be handed entries it never sees

`XREADGROUP ... BLOCK` is a server-side wait. Between the caller cancelling
and Redis processing the closed socket, an arriving entry can be assigned to
the dying consumer. It is then pending for a consumer that never saw it.

Nothing is lost: the entry stays in the pending list and is redelivered
(`redelivered = true`) on the next call that uses the same consumer name.
But the caller cannot tell "delivered and unprocessed" from "delivered and
never seen", and a consumer name that never returns strands the entry until
someone runs `XAUTOCLAIM`, which this service does not expose.

The same window exists for a client talking RESP directly. gRPC does not add
it and cannot remove it.

Consequence for the tests: `an_unacked_entry_is_redelivered_on_the_next_call`
ends the first call by closing the request stream and waiting for the end of
the call, instead of dropping it, so that two calls never read under one
consumer name at the same time.

## 8. Acks need an answer

The draft `XreadgroupResponse` carried only an entry. A caller that sent an
ack had no way to know when, or whether, Redis applied it.

`XreadgroupResponse` is now a `oneof` of `delivery` and `acked`. `acked`
echoes the IDs and reports how many were actually pending, so acknowledging
an ID twice, or one that never existed, is visible (`acknowledged` is lower
than the number of IDs).

This bends the "no `oneof` replies" convention. That rule is about a unary
reply whose shape depends on an option; a stream of events is a different
case, and the lead's draft of `SubscribeResponse` already used a `oneof`.
The convention table could say so.

Other things the reshaped contract refuses, each with a test in
`tests/streams.rs`:

| Misuse | Result |
|---|---|
| First message is not `start` | `INVALID_ARGUMENT`, reason `START_REQUIRED` |
| A second `start` | `INVALID_ARGUMENT`, reason `ACK_REQUIRED` |
| `ack` for a stream not named in `start` | `INVALID_ARGUMENT`, reason `UNKNOWN_STREAM` |
| Group does not exist | `NOT_FOUND`, reason `NOGROUP` (the group is never created implicitly) |

Not prevented: a malformed entry ID in an `ack` reaches Redis and comes back
as `ERR Invalid stream ID`, which maps to `UNKNOWN` (lead finding 5) and
ends the call.

## 9. Bidirectional setup reads the first message inside the handler

A unary handler has its request when it starts. A bidirectional handler has
only a `Streaming<T>`; to validate `start` and answer with a plain status,
it must await the first message before returning.

That works with tonic, Go and Python clients, which send without waiting
for response headers. A client that waits for headers before sending its
first message would deadlock. No such client was found, and none was tested
beyond tonic.

"First message is a different type from the rest" cannot be expressed in
proto. It is a `oneof` plus a runtime check. Two RPCs (`Start` returning a
session, then `Ack`) would type it properly but would need server-side
session state, which is M3's question.

## 10. "Reads again only when the caller has taken the last batch"

The read loop sends entries into a one-slot channel and issues the next
`XREADGROUP` only when the last entry of the batch has been accepted. That
bounds what the server holds to one batch.

It does not bound what is in flight. As in entry 4, HTTP/2 windows accept
entries the caller has not read. And nothing bounds unacknowledged entries:
a caller that reads and never acks is sent the whole stream, all of it
pending.

A real limit would be a credit window: stop reading while more than N
deliveries are unacknowledged. The handler has both numbers. It was left out
for time.

Deliveries and ack confirmations share the one-slot channel. A caller that
sends acks without reading responses will eventually block: the usual
bidirectional flow-control deadlock, not specific to this service.

## 11. The SCAN cursor stays on the server

`Scan` returns pages of keys and never a cursor. A cursor is only meaningful
to the node that issued it, and a stale or foreign one skips keys silently.
The cost is that a scan cannot be resumed after the call ends.

SCAN's own weak guarantees pass through unchanged (duplicates are possible;
keys added during the scan may or may not appear) and are stated in
`keys.proto`. Empty pages are skipped, since with a selective `MATCH` most
pages are empty.

Backpressure is exact here, unlike entries 4 and 10: `try_unfold` runs one
`SCAN` per pull, so no page is fetched before the previous one is accepted.

Not addressed: with a cluster executor, `SCAN` goes to one node and the
stream reports that node's keys as if they were all of them.
`ScanClusterStream` exists but takes a `MultiplexedClusterClient`, so a
handler generic over `RedisExecutor` cannot reach it.

## 12. Deadlines and streams

`Backend::run` carries the call's deadline to each command. For a stream
that means:

| Phase | What the deadline does |
|---|---|
| `Scan`, each page | Carried by `Backend::run`; a late page fails with `DEADLINE_EXCEEDED` |
| `Subscribe` / `Xreadgroup` setup (connect, subscribe, first message) | Bounded by a local `within` helper in `src/streams/mod.rs` |
| An open `Subscribe` or `Xreadgroup` stream | Nothing on the server. The client cancels at its deadline and entry 6 applies. |
| Each `XACK` | Carried by `Backend::run` |

The blocking `XREADGROUP` is not wrapped in `WithDeadline`: it runs on a
plain `RedisConnection`, and cutting a blocking read short on purpose is
what the cancel path already does.

## 13. `Backend::url` only describes a standalone server

Subscriptions and blocking reads open `RedisConnection::connect_url(url)`.
That is wrong for anything else the `E: RedisExecutor` bound allows:

| Backend | What goes wrong |
|---|---|
| Cluster | `Xreadgroup` must connect to the node owning the stream's slot; a URL names one node |
| Sentinel | The URL scheme is not one `RedisConnection::connect_url` accepts |
| Cached or layered client | The dedicated connection has none of the executor's layers (retry, breaker, tracing, credentials provider) |

A `ConnectionFactory` on `Backend` (redis-tower already has the trait, and
`PubSubConnection::connect_with` takes one) would fix the first two. This is
a lead-owned file, so it is a request, not a change.

## 14. tower sees one request per stream

A tower layer in front of these services (timeout, concurrency limit, rate
limit, tracing) wraps the call that returns the response, not the stream.

| Layer | Effect on a streaming RPC |
|---|---|
| Timeout | Covers setup only; the stream outlives it |
| Concurrency limit | The permit is released when the handler returns, so open subscriptions are not counted |
| Tracing / metrics | The span closes when the stream starts; messages are not attributed to it |

None of this was built or measured in M2; it follows from where the layers
sit, and M4 (the stack demo) is the place to check it. The practical point:
each open `Subscribe` or `Xreadgroup` call holds one Redis connection, and
no stock tower layer limits how many there are.

## Requests for lead-owned files

| File | Request |
|---|---|
| `src/error.rs` | Export a helper for adapter-raised statuses with `ErrorInfo`. `streams/mod.rs` has a private `adapter_status(code, reason, message)` that Track A will want too. |
| `src/call.rs` | Something like `Call::within(future)` for bounding the setup phase of a stream by the deadline (private `within` in `streams/mod.rs`). |
| `src/backend.rs` | A connection factory in place of, or beside, `url()` (entry 13). |
| `PLAN.md` | Mark M2 done. Note in the conventions that a stream of events may use a `oneof` (entry 8), and add the new reasons: `SLOW_SUBSCRIBER`, `NO_SUBSCRIPTIONS`, `START_REQUIRED`, `ACK_REQUIRED`, `UNKNOWN_STREAM`, `INVALID_START`, `NO_IDS`, `NO_FIELDS`. |

## Not done

- A credit window on unacknowledged deliveries (entry 10).
- `XAUTOCLAIM` for entries stranded under a dead consumer name (entry 7).
- Changing the subscription set during a call. It is fixed at `Subscribe`.
- Sharded pub/sub (`SSUBSCRIBE`).
- Any client other than tonic. M5 will show whether Python and Go read the
  `oneof` events and the trailing status the same way.
