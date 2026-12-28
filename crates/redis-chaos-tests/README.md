# redis-chaos-tests

Docker-backed compatibility and fault-injection tests for redis-tower.

Normal workspace test runs compile this crate but never start Docker. Every
Docker test is `#[ignore]`-gated and runs only from the scheduled compatibility
workflow or an explicit local command:

```bash
REDIS_TEST_IMAGE=redis:8.8-alpine \
  cargo test -p redis-chaos-tests --test docker_smoke -- --ignored
```

The nightly version matrix starts each server image as a GitHub Actions service
and points the existing `redis-tower` standalone integration suite at it through
`REDIS_URL`. Future true network-partition and container-only fault scenarios
belong in this crate. Process-level scenarios remain in the per-PR integration
suite: its dedicated fixtures cover `ACL SAVE`/`ACL LOAD` with an `aclfile`, and
`REPLICAOF`/`FAILOVER` with primary and replica processes, alongside the existing
crash, freeze, and failover coverage.

## Planned pause and late-reply scenarios

These are test specifications for [#711](https://github.com/joshrotenberg/redis-tower/issues/711).
The Docker smoke test only checks connectivity. The existing
[scripted peer tests](../redis-tower/src/auto_pipeline.rs) cover lost replies
and peers that withhold replies until timeout. The scenarios below exercise
different outcomes under the [cancellation contract](../../docs/DIFFERENTIAL-TESTING.md#cancellation-and-unknown-execution).

Use a fresh factory-backed `AutoPipelineService` in each case, with one worker,
no application retries and a distinct key and probe token. Warm the connection
with a successful PING. Use monotonic timestamps and explicit acknowledgements
to order the steps. Keep a per-connection log of complete commands and replies
through shutdown. For single writes, start dispatch timing when `call`
enqueues INCR. A second INCR on any connection fails the case. These
standalone tests cover client behavior. They do not partition cluster nodes.

### Pause an owned standalone server

1. Extend the [Docker fixture](tests/support/mod.rs) to retain its container ID
   and provide pause, resume and state checks. Use a locally available image.
   Route every client connection through a recording loopback relay dedicated
   to this fixture. Set `response_timeout` to 500 ms. Seed the counter at zero.
   Gate only replacements inside the factory, before opening a new socket.
   For this test use zero backoff and `max_retries: Some(0)` for exactly one
   reconnect attempt. Set `connect_timeout: None` so the attempt stays pending
   at the gate. The supervisor still bounds the entire case.
2. Pause only this container and confirm the paused state. Issue one INCR.
   Require the relay to forward the complete request before the worker times
   out. Keep the server paused until the caller sees `RedisError::CommandTimeout`
   and the relay observes EOF from the client on the old connection. Require
   both within two seconds of dispatch, in either order. A transport error
   instead of the worker timeout fails the case.
3. Confirm the worker is unhealthy and the first reconnect is waiting at the
   gate. Resume the container and verify it is running before releasing the
   gate. Wait for the worker to report a healthy connection before sending
   ECHO. Require the exact token and a GET returning zero or one for the
   counter, all within five seconds of release. At timeout the caller cannot
   tell whether Redis executed INCR. A zero read can race the original write,
   so check replay on the relay.

### Deliver a reply after caller cancellation

Use a scripted loopback peer, with no container. Set `response_timeout` to
two seconds. Have the peer apply one INCR, acknowledge it over a separate
channel and hold its integer reply. Only then drop the response future,
keeping the service alive. The peer knows the write took effect even though
the caller never learned the result. Reserve a slot with `poll_ready` and enqueue
`ECHO <token>` with `call` before releasing the integer reply.

Release within one second of dispatch. Waiting to see ECHO on the wire
before releasing would deadlock the worker draining INCR. When ECHO arrives,
return its token. Require the exact token at the caller within three seconds
of the original dispatch, one execution and one connection. A worker timeout,
reconnect or stale integer at the caller fails the case.

## Planned reply blackhole and jitter scenarios

Run the same pipeline twice, each time with a fresh service and the
[pause fixture setup](#pause-an-owned-standalone-server) from step 1.
Leave Redis running and override `response_timeout` to two seconds for the
entire pipeline. Use the service's own connection for setup. Wait for PONG,
then seed the counter with `SET key 0` on that same connection. After OK,
arm only this connection by ID. Wait for the relay to acknowledge the mode
before sending `ECHO A`, `INCR key`, `ECHO B` together in one `call_pipeline`.
Use distinct tokens for A and B. Start timing just before polling the call.

Forward all requests immediately. In both runs and their teardown variants,
require the relay to log the three complete replies in order (A, integer 1,
B) within one second of dispatch.
Parse RESP frames across read boundaries. Keep reading both directions
independently of downstream delivery. A stalled relay fails this check.
On client EOF, the relay must discard any held frames, close both sockets
and record both closes. Forced cleanup cannot substitute for this evidence.

### Blackhole replies on one connection

Discard all server replies on the armed connection. Keep both sides open
until client EOF. Require zero bytes sent to the client from arming through
close and zero further client bytes after the pipeline. The relay saw Redis
execute INCR. The caller still has an unknown outcome.

Require `RedisError::CommandTimeout` for the whole call and client EOF at
the relay between two and three seconds after dispatch, in either order.
Verify the worker is unhealthy, the replacement is gated and the relay is
accepting before releasing the gate. Leave the replacement untouched.
Within five seconds of release, require healthy status followed by an ECHO
of a fresh token and GET returning exactly `1`. Through shutdown require two
factory calls, two connections on each side of the relay and no replay
of any pipeline command.

### Vary reply delay without losing frames

Hold the three complete replies for 10, 200 and 0 ms respectively, in FIFO
order. Start each timer only when its frame reaches the front of the queue.
Timestamp the start of the timer and the release just before writing the
first byte. Require at least the specified delays. The middle hold must
exceed both other holds by at least 100 ms. Otherwise the fixture failed
to inject the intended variation.

Require the caller to receive exactly A, integer 1 and B in order, at least
210 ms after dispatch and no earlier than the relay's release of B. Disable
the delay, then verify a fresh ECHO token and GET of `1`, all within three
seconds of dispatch. Any error, duplicate command, second factory call or
second connection on either side fails the case.

## Deadlines and cleanup

An independent supervisor owns the fixture and enforces a 45-second limit
per case including setup. Stop the workload by 35 seconds and reserve the
rest for cleanup. On every exit path, including a test panic or cancellation,
the supervisor runs fixture teardown. The fixture must resume any paused
container before its guard stops it. Release reconnect gates and cancel
any pending relay gate without sending held replies. Bound worker shutdown
with `shutdown_timeout`. Abort and join any remaining tasks.
Close sockets and remove the owned container. Verify that no owned listener,
connection, worker or container remains. Exercise cancellation while paused
and while the scripted peer holds the reply in separate teardown tests.

For two separate teardown tests, reuse each relay setup and pipeline.
Replace the caller result and recovery checks with the shutdown checks
below. Skip the follow-up ECHO and GET. Set `response_timeout` to `None`
so a worker timeout cannot mask a shutdown hang.

In the blackhole case, wait for the relay to confirm it discarded all
three replies. In the jitter case, replace the middle timer with a gate.
Wait for confirmation that A was sent and both remaining replies are held.
Keep reading the client socket while the reply gate is closed.

At each barrier, drop the pipeline future with no other work queued. Call
`shutdown_timeout` with a two-second grace period and require
`ShutdownOutcome::Drained`. Once it returns, allow up to one second for
the relay log to show client EOF and both closes. Missing evidence fails
the case before supervisor cleanup. Require one factory call and one
connection on each side of the relay.

Record the fault and recovery timestamps, caller outcomes, command counts,
byte and connection counts on each side, factory calls and cleanup result.
Missing evidence, an unexpected error or a missed deadline fails the case.
