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
and peers that withhold replies until timeout. The two cases below exercise
different outcomes under the [cancellation contract](../../docs/DIFFERENTIAL-TESTING.md#cancellation-and-unknown-execution).

Use a fresh factory-backed `AutoPipelineService` in each case, with one worker,
no application retries and a distinct key and probe token. Warm the connection
with a successful PING. Use monotonic timestamps and explicit acknowledgements
to order the steps. Keep a per-connection log of complete commands and replies
through shutdown. Start dispatch timing when `call` enqueues INCR. A second
INCR on any connection fails either case. These standalone cases exercise
client behavior. Neither tests a partition between cluster nodes.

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

### Deadlines and cleanup

An independent supervisor owns the fixture and enforces a 45-second limit
per case including setup. Stop the workload by 35 seconds and reserve the
rest for cleanup. On every exit path, including a test panic or cancellation,
the supervisor runs fixture teardown. The fixture must resume any paused
container before its guard stops it. Release gates and bound worker shutdown with
`shutdown_timeout`. Abort any remaining tasks and await their termination.
Close sockets and remove the owned container. Verify that no owned listener,
connection, worker or container remains. Exercise cancellation while paused
and while holding the reply in separate teardown tests. Record the fault and
recovery timestamps, caller outcomes, command counts and cleanup result.
Missing evidence, an unexpected error or a missed deadline fails the case.
