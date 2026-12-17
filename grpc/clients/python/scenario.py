"""The M5 scenario, Python edition.

Uses only the stubs `grpc_tools.protoc` generates from
`grpc/proto/redistower/v1/*.proto`, plus grpcio and grpcio-status. There is
deliberately no wrapper layer: every call below is the raw generated surface.

Prints one normalized line per step. `clients/go/main.go` prints the same
lines; `clients/run.sh` diffs the two transcripts.
"""

import os
import queue
import sys
import time

import grpc
from google.protobuf import duration_pb2
from google.rpc import error_details_pb2
from grpc_status import rpc_status

from redistower.v1 import (
    common_pb2,
    hashes_pb2,
    hashes_pb2_grpc,
    keys_pb2,
    keys_pb2_grpc,
    pubsub_pb2,
    pubsub_pb2_grpc,
    scripting_pb2,
    scripting_pb2_grpc,
    sorted_sets_pb2,
    sorted_sets_pb2_grpc,
    streams_pb2,
    streams_pb2_grpc,
    strings_pb2,
    strings_pb2_grpc,
)

# Every call gets a deadline, so a hung step fails instead of hanging run.sh.
T = 10.0

KEYS = [
    b"m5:str",
    b"m5:empty",
    b"m5:bin",
    b"m5:ttl",
    b"m5:hash",
    b"m5:zset",
    b"m5:stream",
]


def emit(step, text):
    print(f"{step} {text}", flush=True)


def q(data):
    """Bytes as a double-quoted string: printable ASCII as is, the rest \\xNN."""
    out = []
    for byte in data:
        if byte in (0x22, 0x5C):
            out.append("\\" + chr(byte))
        elif 0x20 <= byte < 0x7F:
            out.append(chr(byte))
        else:
            out.append(f"\\x{byte:02x}")
    return '"' + "".join(out) + '"'


def qs(text):
    return q(text.encode("utf-8"))


def opt(message, field):
    """An `optional bytes` field: <absent> or the quoted value."""
    return q(getattr(message, field)) if message.HasField(field) else "<absent>"


def render(value):
    """The dynamic `Value`, recursively, as kind:payload."""
    kind = value.WhichOneof("kind")
    if kind is None:
        return "unset"
    if kind == "null":
        return "null"
    if kind == "data":
        return "data:" + q(value.data)
    if kind == "status":
        return "status:" + qs(value.status)
    if kind == "integer":
        return f"integer:{value.integer}"
    if kind == "double":
        return f"double:{value.double:.3f}"
    if kind == "boolean":
        return "boolean:" + ("true" if value.boolean else "false")
    if kind == "big_number":
        return "big_number:" + value.big_number
    if kind == "array":
        return "array[" + ", ".join(render(v) for v in value.array.values) + "]"
    if kind == "set":
        return "set[" + ", ".join(render(v) for v in value.set.values) + "]"
    if kind == "map":
        return (
            "map{"
            + ", ".join(
                f"{render(e.key)} => {render(e.value)}" for e in value.map.entries
            )
            + "}"
        )
    if kind == "error":
        return f"error:{value.error.prefix}:{qs(value.error.message)}"
    raise AssertionError(f"unknown Value kind {kind}")


def describe_error(err):
    """Status code, then the ErrorInfo detail from grpc-status-details-bin."""
    code = err.code()
    line = f"code={code.name}({code.value[0]})"
    status = rpc_status.from_call(err)
    if status is None:
        return line + " details=<none>"
    for detail in status.details:
        if detail.Is(error_details_pb2.ErrorInfo.DESCRIPTOR):
            info = error_details_pb2.ErrorInfo()
            detail.Unpack(info)
            line += f" domain={info.domain} reason={info.reason}"
    return line + f" message={qs(status.message)}"


def main():
    target = os.environ.get("GRPC_TARGET", "127.0.0.1:50051")
    channel = grpc.insecure_channel(target)

    strings = strings_pb2_grpc.StringsStub(channel)
    hashes = hashes_pb2_grpc.HashesStub(channel)
    sorted_sets = sorted_sets_pb2_grpc.SortedSetsStub(channel)
    scripting = scripting_pb2_grpc.ScriptingStub(channel)
    keys = keys_pb2_grpc.KeysStub(channel)
    pubsub = pubsub_pb2_grpc.PubSubStub(channel)
    streams = streams_pb2_grpc.StreamsStub(channel)

    def eval_(script, keys=(), args=()):
        return scripting.Eval(
            scripting_pb2.EvalRequest(script=script, keys=keys, args=args), timeout=T
        ).result

    # 00: a clean slate, so the scenario can be rerun against one server.
    result = eval_("return redis.call('DEL', unpack(KEYS))", keys=KEYS)
    emit("00 reset", "kind=" + result.WhichOneof("kind"))

    # 01-03: Set and Get, with a present, an absent, an empty and a binary value.
    resp = strings.Set(strings_pb2.SetRequest(key=b"m5:str", value=b"hello"), timeout=T)
    emit("01 set", f"key={q(b'm5:str')} applied={str(resp.applied).lower()}")
    resp = strings.Get(strings_pb2.GetRequest(key=b"m5:str"), timeout=T)
    emit("02 get present", "value=" + opt(resp, "value"))
    resp = strings.Get(strings_pb2.GetRequest(key=b"m5:missing"), timeout=T)
    emit("03 get absent", "value=" + opt(resp, "value"))
    strings.Set(strings_pb2.SetRequest(key=b"m5:empty", value=b""), timeout=T)
    resp = strings.Get(strings_pb2.GetRequest(key=b"m5:empty"), timeout=T)
    emit("04 get empty", "value=" + opt(resp, "value"))
    strings.Set(
        strings_pb2.SetRequest(key=b"m5:bin", value=b"\x00\xff\"hi\\\n"), timeout=T
    )
    resp = strings.Get(strings_pb2.GetRequest(key=b"m5:bin"), timeout=T)
    emit("05 get binary", "value=" + opt(resp, "value"))

    # 06: IF_ABSENT on an existing key is not applied and leaves the value.
    resp = strings.Set(
        strings_pb2.SetRequest(
            key=b"m5:str",
            value=b"other",
            condition=strings_pb2.SET_CONDITION_IF_ABSENT,
        ),
        timeout=T,
    )
    after = strings.Get(strings_pb2.GetRequest(key=b"m5:str"), timeout=T)
    emit(
        "06 set if_absent",
        f"applied={str(resp.applied).lower()} value={opt(after, 'value')}",
    )

    # 07: a TTL, as a google.protobuf.Duration.
    resp = strings.Set(
        strings_pb2.SetRequest(
            key=b"m5:ttl", value=b"temp", ttl=duration_pb2.Duration(seconds=60)
        ),
        timeout=T,
    )
    ttl = eval_(
        "local t = redis.call('PTTL', KEYS[1]) "
        "if t > 50000 and t <= 60000 then return 1 else return 0 end",
        keys=[b"m5:ttl"],
    )
    emit("07 set ttl", f"applied={str(resp.applied).lower()} ttl_in_range={render(ttl)}")

    # 08: Mget with a missing key in the middle.
    resp = strings.Mget(
        strings_pb2.MgetRequest(keys=[b"m5:str", b"m5:missing", b"m5:ttl"]), timeout=T
    )
    emit("08 mget", " ".join(opt(v, "value") for v in resp.values))

    # 09: Hgetall. Redis does not promise field order, so sort.
    eval_(
        "return redis.call('HSET', KEYS[1], 'b', '2', 'a', '1', 'c', '')",
        keys=[b"m5:hash"],
    )
    resp = hashes.Hgetall(hashes_pb2.HgetallRequest(key=b"m5:hash"), timeout=T)
    pairs = sorted((f.field, f.value) for f in resp.fields)
    emit("09 hgetall", " ".join(f"{q(k)}={q(v)}" for k, v in pairs))

    # 10-11: Zrange and ZrangeWithScores are two RPCs with two reply types.
    eval_(
        "return redis.call('ZADD', KEYS[1], '2.25', 'two', '1.5', 'one', '3', 'three')",
        keys=[b"m5:zset"],
    )
    resp = sorted_sets.Zrange(
        sorted_sets_pb2.ZrangeRequest(key=b"m5:zset", start=0, stop=-1), timeout=T
    )
    emit("10 zrange", " ".join(q(m) for m in resp.members))
    resp = sorted_sets.ZrangeWithScores(
        sorted_sets_pb2.ZrangeWithScoresRequest(key=b"m5:zset", start=-2, stop=-1),
        timeout=T,
    )
    emit(
        "11 zrange_with_scores",
        " ".join(f"{q(m.member)}:{m.score:.3f}" for m in resp.members),
    )

    # 12: Eval returning a nested dynamic Value.
    result = eval_(
        "redis.setresp(3) "
        "return {1, ARGV[1], {-3, 'four', {double = 2.5}}, {map = {k = 'v'}}, "
        "true, redis.status_reply('FINE')}",
        args=[b"two"],
    )
    emit("12 eval nested", render(result))

    # 13: WRONGTYPE as a status code plus google.rpc.ErrorInfo.
    try:
        strings.Get(strings_pb2.GetRequest(key=b"m5:hash"), timeout=T)
        emit("13 wrongtype", "no error")
    except grpc.RpcError as err:
        emit("13 wrongtype", describe_error(err))

    # 14: a unary call that exceeds its deadline. The script spins for far
    # longer than the 100 ms allowed.
    try:
        scripting.Eval(
            scripting_pb2.EvalRequest(
                script="local i = 0 while i < tonumber(ARGV[1]) do i = i + 1 end return i",
                args=[b"5000000"],
            ),
            timeout=0.1,
        )
        emit("14 deadline unary", "no error")
    except grpc.RpcError as err:
        emit("14 deadline unary", f"code={err.code().name}({err.code().value[0]})")

    # The abandoned script is still running in Redis. The next call queues
    # behind it and must get its own reply, not the script's.
    resp = strings.Get(strings_pb2.GetRequest(key=b"m5:str"), timeout=T)
    emit("14 get after deadline", "value=" + opt(resp, "value"))

    # 15: a deadline on a stream with nothing to deliver.
    call = pubsub.Subscribe(
        pubsub_pb2.SubscribeRequest(channels=[b"m5:quiet"]), timeout=0.5
    )
    events = []
    try:
        for event in call:
            events.append(event.WhichOneof("event"))
        events.append("end")
    except grpc.RpcError as err:
        events.append(f"code={err.code().name}({err.code().value[0]})")
    emit("15 deadline stream", " ".join(events))

    # 16-17: Keys.Scan as a server stream. Small pages, so there are several.
    found = set()
    for page in keys.Scan(
        keys_pb2.ScanRequest(pattern=b"m5:*", count_hint=2), timeout=T
    ):
        found.update(page.keys)
    emit("16 scan", " ".join(q(k) for k in sorted(found)))
    found = set()
    for page in keys.Scan(
        keys_pb2.ScanRequest(pattern=b"m5:*", type_filter="hash"), timeout=T
    ):
        found.update(page.keys)
    emit("17 scan type_filter", " ".join(q(k) for k in sorted(found)))

    # 18-21: Subscribe, Publish, then cancel the subscription.
    call = pubsub.Subscribe(
        pubsub_pb2.SubscribeRequest(channels=[b"m5:chan"], patterns=[b"m5:ch*"]),
        timeout=T,
    )
    events = iter(call)
    emit("18 subscribe", "event=" + next(events).WhichOneof("event"))
    resp = pubsub.Publish(
        pubsub_pb2.PublishRequest(channel=b"m5:chan", payload=b"ping"), timeout=T
    )
    emit("19 publish", f"receivers={resp.receivers}")
    lines = []
    for _ in range(2):
        event = next(events)
        assert event.WhichOneof("event") == "message"
        m = event.message
        lines.append(
            f"channel={q(m.channel)} payload={q(m.payload)} pattern={opt(m, 'pattern')}"
        )
    for line in sorted(lines):
        emit("20 message", line)
    call.cancel()
    try:
        next(events)
        emit("21 cancel", "stream still open")
    except StopIteration:
        emit("21 cancel", "end")
    except grpc.RpcError as err:
        emit("21 cancel", f"code={err.code().name}({err.code().value[0]})")
    # The server unsubscribes by closing its Redis connection, slightly after
    # the cancel, so poll until nobody is listening.
    receivers = -1
    for _ in range(100):
        receivers = pubsub.Publish(
            pubsub_pb2.PublishRequest(channel=b"m5:chan", payload=b"late"), timeout=T
        ).receivers
        if receivers == 0:
            break
        time.sleep(0.02)
    emit("22 publish after cancel", f"receivers={receivers}")

    # 23-29: Xadd, then Xreadgroup with explicit acks over a bidirectional
    # stream. Entry IDs are timestamps, so they are printed as id1, id2.
    result = eval_(
        "return redis.call('XGROUP', 'CREATE', KEYS[1], ARGV[1], '0', 'MKSTREAM')",
        keys=[b"m5:stream"],
        args=[b"m5-group"],
    )
    names = {}
    for n in (1, 2):
        resp = streams.Xadd(
            streams_pb2.XaddRequest(
                key=b"m5:stream",
                fields=[
                    streams_pb2.StreamField(field=b"n", value=str(n).encode()),
                ],
            ),
            timeout=T,
        )
        names[resp.id] = f"id{n}"
    ids = list(names)
    emit("23 xadd", f"group={render(result)} entries={len(names)}")

    def entry_line(delivery):
        e = delivery.entry
        fields = " ".join(f"{q(f.field)}={q(f.value)}" for f in e.fields)
        return (
            f"stream={q(e.stream)} id={names.get(e.id, '?')} {fields} "
            f"redelivered={str(delivery.redelivered).lower()}"
        )

    def acked_line(acked):
        return (
            f"stream={q(acked.stream)} ids={','.join(names.get(i, '?') for i in acked.ids)} "
            f"acknowledged={acked.acknowledged}"
        )

    def open_consumer():
        """A bidi call. grpcio wants the requests as an iterator, so feed it
        from a queue; `None` closes the request side."""
        outbox = queue.Queue()
        call = streams.Xreadgroup(iter(outbox.get, None), timeout=T)
        outbox.put(
            streams_pb2.XreadgroupRequest(
                start=streams_pb2.XreadgroupStart(
                    group=b"m5-group", consumer=b"m5-consumer", streams=[b"m5:stream"]
                )
            )
        )
        return outbox, call, iter(call)

    def ack(outbox, entry_id):
        outbox.put(
            streams_pb2.XreadgroupRequest(
                ack=streams_pb2.XreadgroupAck(stream=b"m5:stream", ids=[entry_id])
            )
        )

    def finish(outbox, call, responses):
        outbox.put(None)
        for _ in responses:
            return "unexpected event"
        return f"code={call.code().name}({call.code().value[0]})"

    # First call: two new entries, acknowledge only the first.
    outbox, call, responses = open_consumer()
    for _ in range(2):
        event = next(responses)
        assert event.WhichOneof("event") == "delivery"
        emit("24 xreadgroup delivery", entry_line(event.delivery))
    ack(outbox, ids[0])
    event = next(responses)
    assert event.WhichOneof("event") == "acked"
    emit("25 xreadgroup acked", acked_line(event.acked))
    emit("26 xreadgroup close", finish(outbox, call, responses))

    # Second call, same consumer name: the unacknowledged entry comes back.
    outbox, call, responses = open_consumer()
    event = next(responses)
    assert event.WhichOneof("event") == "delivery"
    emit("27 xreadgroup redelivery", entry_line(event.delivery))
    ack(outbox, ids[1])
    emit("28 xreadgroup acked", acked_line(next(responses).acked))
    ack(outbox, ids[1])
    emit("28 xreadgroup acked again", acked_line(next(responses).acked))
    emit("29 xreadgroup close", finish(outbox, call, responses))

    # 30: an error on a stream. The group does not exist.
    outbox = queue.Queue()
    call = streams.Xreadgroup(iter(outbox.get, None), timeout=T)
    outbox.put(
        streams_pb2.XreadgroupRequest(
            start=streams_pb2.XreadgroupStart(
                group=b"m5-nogroup", consumer=b"m5-consumer", streams=[b"m5:stream"]
            )
        )
    )
    try:
        next(iter(call))
        emit("30 xreadgroup nogroup", "no error")
    except grpc.RpcError as err:
        emit("30 xreadgroup nogroup", describe_error(err))
    finally:
        outbox.put(None)

    channel.close()
    emit("31 done", "ok")


if __name__ == "__main__":
    try:
        main()
    except grpc.RpcError as err:
        print(f"FAILED: {err.code().name}: {err.details()}", file=sys.stderr)
        sys.exit(1)
