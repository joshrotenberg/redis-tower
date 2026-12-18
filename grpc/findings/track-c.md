# Findings: Track C (M5, stock clients)

One scenario, written twice against stock generated stubs: Python
(`clients/python/scenario.py`) and Go (`clients/go/main.go`). No wrapper
layer in either. `clients/run.sh` generates the stubs, runs both against the
sidecar and diffs the transcripts.

Every entry below was observed in this container. Versions: Redis 7.0.15,
Python 3.13.18, grpcio / grpcio-tools / grpcio-status 1.86.1 (bundled
libprotoc 35.1), protobuf 7.37.0, Go 1.24.7, grpc-go 1.80.0,
protoc-gen-go 1.36.11, protoc-gen-go-grpc 1.6.0. "Probe" means a throwaway
script run against the sidecar and not kept in the tree; its output is
quoted.

## Summary

| # | Finding | Python | Go | Verdict |
|---|---|---|---|---|
| 1 | The contract holds: 36 transcript lines, byte-identical | same | same | Worked |
| 2 | RPC names come out verbatim | `stub.Mget`, `stub.Hgetall`, `stub.Xreadgroup` | `c.Mget`, `c.Hgetall`, `c.Xreadgroup` | Worked; D4 pays off |
| 3 | `optional bytes`: reading an absent value | `b''` unless you call `HasField` | `nil` slice | Python fails silently |
| 4 | `optional bytes`: sending an empty value | `b""` is present, `None` is absent | `[]byte{}` is present, `nil` is absent, `nilSlice[:0]` is absent | Go has a trap |
| 5 | `bytes` against `str` | `TypeError` at runtime for `str` into `bytes`; `bytes` into `string` is accepted | compile-time both ways | Python is asymmetric |
| 6 | Reading a `oneof` | `WhichOneof("event")` returns a string | type switch on wrapper types | Both verbose; wrong-arm reads are silent in both |
| 7 | Building a `oneof` | one keyword argument | two nested struct literals | Go is noisy |
| 8 | The dynamic `Value` | 11-branch `if` chain on strings | 11-case type switch | Same cost; no surprise |
| 9 | Enum names | `strings_pb2.SET_CONDITION_IF_ABSENT`, a plain `int` | `pb.SetCondition_SET_CONDITION_IF_ABSENT` | Go stutters; both are open |
| 10 | Status code names differ | `FAILED_PRECONDITION`, `CANCELLED` | `FailedPrecondition`, `Canceled` | A transcript needs a workaround |
| 11 | Getting `ErrorInfo` out | 6 lines, 2 extra packages | 4 lines, 1 extra module | Go fails silently if the type is not linked |
| 12 | Deadlines | `timeout=` per call | `context.WithTimeout` | 40/40 `DEADLINE_EXCEEDED` in both |
| 13 | A missed deadline delays the next caller | observed | observed | Scenario had to change |
| 14 | Cancelling and ending a stream | `call.cancel()`; `RpcError`; `StopIteration` | `cancel()`; `Canceled`; `io.EOF` | Three spellings each |
| 15 | Bidirectional calls | request iterator fed from a `queue.Queue` | `Send` / `Recv` / `CloseSend` | Python needs plumbing |
| 16 | No `go_package` in the protos | n/a | 18 `M` flags, or generation fails | Request to the lead |
| 17 | Package `redistower.v1` | imports cleanly; gen root must be on `sys.path` | fine once mapped; default package name would be `v1` | Worked |
| 18 | Generated code pins its runtime | version checks at import | none seen | Operational note |
| 19 | A service in the stubs but not on the server answers with an empty status | `UNIMPLEMENTED` | `Unimplemented` | As PLAN.md says; no longer reachable once M3 is merged |
| 20 | Data setup needed `Eval` five times | same | same | Scope note |

## 1. The contract holds

`clients/run.sh` exits 0 and reports `36 identical lines from Python and Go`.
Three consecutive full runs passed. The transcript is also compared with the
checked-in `clients/expected.txt`, so two clients that agree on a wrong
answer still fail.

Covered: `Set`/`Get` (present, absent, empty, binary), `IF_ABSENT` not
applied, TTL, `Mget` with a hole, `Hgetall`, `Zrange`, `ZrangeWithScores`,
nested `Eval`, WRONGTYPE with `ErrorInfo`, a unary and a streaming deadline,
`Scan` (paged, and with `type_filter`), `Subscribe`/`Publish`/cancel,
`Xadd`/`Xreadgroup` with acks, a redelivery and a double ack, and `NOGROUP`
as an error on a stream. No step was skipped.

Normalization the transcript needed, none of it caused by the contract:
hash fields and scan keys are sorted (Redis promises no order), stream IDs
are printed as `id1`/`id2` (they are timestamps), doubles are printed with
`%.3f` (Python prints `3.0`, Go prints `3`), and status codes go through
entry 10's workaround.

Size: `scenario.py` is 445 lines, `main.go` is 519. Generated code: 1492
lines of Python, 5064 of Go (`wc -l`).

## 2. RPC names come out verbatim

Neither generator changes the case of a method name, so the one-token-one-word
rule (D4) gives the same spelling in both:

```text
Python probe: dir(StringsStub) -> ['Get', 'Mget', 'Set']; dir(StreamsStub) -> ['Xadd', 'Xreadgroup']
Go:   func (c *stringsClient) Mget(...)   func (c *hashesClient) Hgetall(...)   func (c *streamsClient) Xreadgroup(...)
```

tonic is the odd one out: it snake-cases (`client.mget`), which is where
`MGet` would have become `m_get` (lead finding 2). In Python and Go `MGet`
would have survived unchanged, so the rule is needed for Rust and harmless
elsewhere. Python methods are PascalCase, which is not Python style, but it
is what every grpcio user already sees.

## 3. Reading an absent `optional bytes`

```text
Python probe: GetResponse().value -> b''     GetResponse().HasField("value") -> False
Go probe:     (&pb.GetResponse{}).Value == nil -> true
```

In Python a missing key and an empty string read the same through the
attribute. Only `HasField("value")` tells them apart, and nothing prompts
for it. The scenario's steps 03 and 04 (`value=<absent>` and `value=""`)
exist to pin this; a Python client written as `if resp.value:` would report
both as missing.

Go is better here: the field is a plain `[]byte` and `nil` is absence.
`GetValue()` returns the same slice, so the getter does not hide it.

The `OptionalBytes` wrapper in `MgetResponse` reads identically
(`v.HasField("value")` / `v.Value == nil`): one more hop, no new surprise.

## 4. Sending an empty `optional bytes` from Go

```text
Go probe, marshalled size of ScanRequest by Pattern value:
  nil -> 0    []byte{} -> 2    []byte("") -> 2    nilSlice[:0] -> 0
Python probe: ScanRequest() -> 0    ScanRequest(pattern=None) -> 0    ScanRequest(pattern=b"") -> 2
```

In Go, presence of an `optional bytes` field is "the slice is not nil". An
empty slice that happens to be nil (the result of slicing a nil slice, or of
many helper functions) is silently sent as absent. For `ScanRequest.pattern`
that means "match the empty pattern" becomes "no pattern, match everything".
Scalar optionals do not have this problem; they are pointers
(`CountHint: proto.Uint64(2)`, `TypeFilter: proto.String("hash")`).

## 5. `bytes` against `str`

Go: both directions are compile errors. Every key literal is
`[]byte("m5:str")`, and a list of keys is `[][]byte{[]byte("a"), ...}`,
which is the largest single source of noise in `main.go`.

Python is checked at runtime and only in one direction:

```text
GetRequest(key="m5:str")          -> TypeError: expected bytes, str found
EvalRequest(script=b"return 1")   -> accepted; r.script reads back as str 'return 1'
EvalRequest(script=b"\xff")       -> UnicodeDecodeError
```

The "keys and values are `bytes`, never `string`" convention costs a `b`
prefix per literal in Python and catches the mistake immediately. The
`string` fields (`script`, `status`, stream IDs, `type_filter`) accept
either type.

## 6. Reading a `oneof`

```python
kind = event.WhichOneof("event")        # "subscribed" | "message" | None
```
```go
switch event.GetEvent().(type) {
case *pb.SubscribeResponse_Subscribed:
case *pb.SubscribeResponse_Message:
}
```

Python dispatches on a string that names the oneof and its arm; a typo in
either is a runtime `ValueError` or a branch that never matches. Go's type
switch is checked by the compiler, but the wrapper type
(`SubscribeResponse_Subscribed`) sits beside the message type (`Subscribed`)
and is easy to confuse with it. Go has no `WhichOneof`: printing the arm's
name needs the switch or reflection (`kindName` in `main.go`).

Reading the wrong arm is silent in both:

```text
Python probe: SubscribeResponse(subscribed=...).message.payload -> b''
Go probe:     ev.GetMessage() == nil -> true;  ev.GetMessage().GetPayload() -> ""
```

Go's getters are nil-safe, so a chain through the wrong arm returns zero
values instead of failing. For `XreadgroupResponse`, treating an `acked`
event as a `delivery` yields an entry with an empty ID and no error.

## 7. Building a `oneof`

```python
streams_pb2.XreadgroupRequest(start=streams_pb2.XreadgroupStart(group=b"g", ...))
```
```go
&pb.XreadgroupRequest{Action: &pb.XreadgroupRequest_Start{
    Start: &pb.XreadgroupStart{Group: []byte("g"), ...},
}}
```

The Go form names the oneof (`Action`), the wrapper (`XreadgroupRequest_Start`),
the field (`Start`) and the message (`XreadgroupStart`). Track B's finding 9
(the first message of a bidirectional call is a different type from the
rest, expressed as a oneof plus a runtime check) is paid for again on every
client, most visibly in Go.

## 8. The dynamic `Value`

A full renderer is 11 branches in both languages (`render` in each client),
about 30 lines. Nothing went wrong. Field names `set`, `map`, `double` and
`null` shadow builtins or keywords in neither language as attributes; Go
gets `Value_Set`, `Value_Map`, `Value_Double`, `Value_Null`.

`Eval` is the only place the scenario touches `Value`, and it is also the
only RPC where the caller cannot know the reply shape from the stub. The
typed RPCs needed no dispatch at all.

Observed while writing step 12, not a client matter: a Lua table with a nil
in it is truncated at the nil by Redis, so `Null` never appears inside an
array returned from a script.

## 9. Enum names

```text
Python: strings_pb2.SET_CONDITION_IF_ABSENT           (also strings_pb2.SetCondition.SET_CONDITION_IF_ABSENT)
Go:     pb.SetCondition_SET_CONDITION_IF_ABSENT
```

The `SET_CONDITION_` prefix is required proto style (enum values share the
package scope) and Go then prefixes the type name again. Python hoists the
values to module level, so the prefix is the only thing keeping them apart
from other enums in the file.

Neither language stops an unknown value (confirming Track A's finding 4 from
two more clients):

```text
Python probe: SetRequest(condition=99)  -> INVALID_ARGUMENT "unknown SetCondition value"
Go probe:     SetRequest{Condition: 99} -> InvalidArgument  "unknown SetCondition value"
```

A Python enum value is a plain `int` (`type(...).__name__ -> 'int'`), so
nothing distinguishes `SetCondition` from any other integer.

## 10. Status code names differ between runtimes

```text
Python: str(e.code()) -> StatusCode.FAILED_PRECONDITION    e.code().name -> FAILED_PRECONDITION    e.code().value -> (9, 'failed precondition')
Go:     status.Code(err) prints FailedPrecondition, Canceled, DeadlineExceeded, NotFound
```

grpc-go prints its own CamelCase names, with the American spelling
`Canceled`. The canonical name is not exported, so `main.go` converts the
number through the `google.rpc.Code` enum from genproto
(`codepb.Code(c).String()`) to print `CANCELLED`. Anyone logging or
matching on code names across languages hits this; the number is the only
portable form. The transcript prints both: `code=FAILED_PRECONDITION(9)`.

The `ErrorInfo` `reason` and `domain` are plain strings and identical
everywhere, which is an argument for matching on `reason`, not on the code.

## 11. Getting `ErrorInfo` out of an error

Both clients print:

```text
13 wrongtype code=FAILED_PRECONDITION(9) domain=redis reason=WRONGTYPE message="WRONGTYPE Operation against a key holding the wrong kind of value"
30 xreadgroup nogroup code=NOT_FOUND(5) domain=redis reason=NOGROUP message="NOGROUP No such key 'm5:stream' or consumer group 'm5-nogroup' in XREADGROUP with GROUP option"
```

| | Python | Go |
|---|---|---|
| Extra dependencies | `grpcio-status`, `googleapis-common-protos` | `google.golang.org/genproto/googleapis/rpc` |
| Code (see `describe_error` / `describeError`) | `rpc_status.from_call(err)`, loop, `detail.Is(ErrorInfo.DESCRIPTOR)`, `detail.Unpack(info)`: 6 lines | `status.Convert(err).Details()`, type assertion to `*errdetails.ErrorInfo`: 4 lines |
| Works on a stream error | yes (step 30) | yes (step 30) |
| Raw trailer visible | `e.trailing_metadata()` has `grpc-status-details-bin` | `grpc.Trailer(&md)` has it |

The trailer both saw (Python probe):

```text
('grpc-status-details-bin', b'\x08\t\x12AWRONGTYPE Operation ...\x1a>\n(type.googleapis.com/google.rpc.ErrorInfo\x12\x12\n\tWRONGTYPE\x12\x05redis')
```

Go has a silent failure. `Details()` can only decode types linked into the
binary. A probe identical to the scenario but without the `errdetails`
import printed:

```text
detail without errdetails linked: *errors.prefixError proto: not found
```

No error is returned; the detail is just an `error` value in the slice, and
a type assertion to `*errdetails.ErrorInfo` quietly does not match. A Go
caller that inspects details through a helper package, and never names
`errdetails` itself, loses every `reason`.

Python cannot hit the same thing because `Unpack` needs the class in hand,
but `from_call` returns `None` when the trailer is missing, which is one
more case to handle.

Neither language surfaces `reason` without this code: Go's `err.Error()` is
`rpc error: code = FailedPrecondition desc = WRONGTYPE Operation against...`,
so in practice the reason is also the first word of the message.

## 12. Deadlines

```python
scripting.Eval(request, timeout=0.1)
```
```go
ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
defer cancel()
scripting.Eval(ctx, request)
```

Python takes the deadline per call, as a float of seconds; the scenario
passes it on every call (what a call without one does was not measured). Go's deadline rides on the context,
so one context can bound a group of calls.

Track A's finding 1 says tonic answers an expired deadline with `CANCELLED`
and a client reports `DEADLINE_EXCEEDED`. Measured from both stock clients,
a 30 ms deadline on a script that spins for about 230 ms, 40 calls each:

```text
Python probe: {('DEADLINE_EXCEEDED', 'Deadline Exceeded'): 40}
Go probe:     map[DeadlineExceeded/context deadline exceeded:40]
```

The client's own timer won every time; tonic's `CANCELLED` never reached
either caller. The message text differs (`Deadline Exceeded` against
`context deadline exceeded`) because each runtime writes its own, so the
transcript prints the code only. Because the status is generated locally it
carries no `ErrorInfo`: a caller cannot tell from the error whether the
adapter's `COMMAND_TIMEOUT` path ran.

A deadline on an open stream behaves the same in both (step 15):
`subscribed`, then `DEADLINE_EXCEEDED`.

## 13. A missed deadline delays the next caller

The first full run failed with a real difference:

```text
-15 deadline stream code=DEADLINE_EXCEEDED(4)
+15 deadline stream subscribed code=DEADLINE_EXCEEDED(4)
```

Step 14 abandons a script after 100 ms. The script keeps running in Redis
(about 0.5 s), and Redis is single-threaded, so the `Subscribe` in step 15
could not be confirmed inside its own 500 ms deadline in one of the two
runs. The fix was a step in between, `14 get after deadline`, a `Get` with
a normal deadline that waits for Redis to come back.

Two things follow. A deadline frees the caller, not the server: other
callers of the same sidecar wait behind the abandoned command, and nothing
in their own errors says why. And that step is Track A's finding 2 seen
from outside: after the timed-out `Eval`, the next reply on the shared
connection is `value="hello"`, the right key's value, in both languages.

## 14. Cancelling and ending a stream

| Event | Python | Go |
|---|---|---|
| Cancel | `call.cancel()` on the object returned by the stub | call the `cancel` function of the context the stream was opened with |
| What the reader sees after a cancel | `next()` raises `grpc.RpcError`, code `CANCELLED` | `Recv()` returns an error, code `Canceled` |
| Normal end | `StopIteration`; then `call.code()` is `OK` | `Recv()` returns `io.EOF` |
| Error end | `grpc.RpcError` from `next()` | error from `Recv()` |

In Python the call object is at once an iterator, a future and the handle
for `cancel()`, `code()` and `trailing_metadata()`; none of that is visible
in the generated stub, which declares only the method. In Go, cancellation
is not a method of the stream at all, so the context has to be kept beside
it: the scenario opens each stream with its own context for that reason.
`io.EOF` meaning "status OK" is a convention to know, not something the
types say.

The cancel reached Redis in both: `22 publish after cancel receivers=0`,
after `19 publish receivers=2`. It is not instant (Track B's finding 6);
both clients poll `Publish` until the count drops.

## 15. Bidirectional calls

Go's generated `grpc.BidiStreamingClient[XreadgroupRequest, XreadgroupResponse]`
has `Send`, `Recv` and `CloseSend`, and the ack loop reads top to bottom.

grpcio's synchronous API takes the requests as an iterator, which it drains
on its own thread. To send an ack in response to a delivery the caller has
to build the bridge:

```python
outbox = queue.Queue()
call = streams.Xreadgroup(iter(outbox.get, None), timeout=T)
outbox.put(start)          # send
outbox.put(None)           # close the request side
```

It works, but it is the one place where Python needed a pattern that is
not in the stub. (`grpc.aio` has `write`/`read`/`done_writing`; it was not
tried.) A probe that never closed the iterator still exited cleanly, with
the call open and after an error.

Track B's finding 9 asked whether a client that waits for response headers
before sending would deadlock on `start`. Neither stock client does: both
sent `start` first and got their deliveries.

The contract's behaviour came out the same in both: two deliveries, one
ack (`acknowledged=1`), close gives `OK`; second call redelivers `id2` with
`redelivered=true`; acking it twice gives `acknowledged=1` then
`acknowledged=0`.

## 16. The protos have no `go_package`

```text
protoc-gen-go: unable to determine Go import path for "redistower/v1/common.proto"
Please specify either:
	• a "go_package" option in the .proto source file, or
	• a "M" argument on the command line.
```

`run.sh` works around it with one `--go_opt=M<file>=<path>;redistowerv1`
and one `--go-grpc_opt=M...` per file: 18 flags for 9 files, built in a
loop. Every file must be mapped, including ones the client does not use,
because they import each other.

Without the `;redistowerv1` suffix the Go package is named after the last
path element (probe: `package v1`), which every importer would then alias.

Request to the lead: add
`option go_package = "<module>/redistower/v1;redistowerv1";` to each proto.
It is the only language option the stock toolchain insisted on. Python
needs none.

## 17. The package name `redistower.v1`

Python: `from redistower.v1 import strings_pb2, strings_pb2_grpc` works
with the output root on `PYTHONPATH`. protoc writes no `__init__.py` (0
found), so these are namespace packages, and `v1` being a valid identifier
matters. The generated files import each other absolutely
(`from redistower.v1 import common_pb2 as ...`), so the output cannot be
moved under another package without rewriting imports. The venv has no
`redis` package, so lead finding 1 was not re-tested; nothing named
`redistower` collided.

Go: the proto package only appears in the registered full names
(`redistower.v1.GetRequest`) and the method paths; the Go package name is
whatever entry 16 sets.

One file per command group means one import pair per group in Python: 14
imported modules for 7 services. Go flattens all of it into one package.

## 18. Generated code pins its runtime

Python stubs check versions when imported:

```text
strings_pb2_grpc.py: GRPC_GENERATED_VERSION = '1.86.1'  -> RuntimeError if the installed grpcio is older
strings_pb2.py:      _runtime_version.ValidateProtobufRuntimeVersion(PUBLIC, 7, 35, ...)
```

So "generate once, commit, run anywhere" does not hold for Python: stubs
must be generated with tools no newer than the runtime. That was read from
the generated source, not triggered. `run.sh` regenerates on every run and
pins everything in `python/requirements.txt`.

Go: grpc-go 1.86.0, the newest release, requires Go 1.26, and the `go`
command tried to download a newer toolchain (`switching to go1.26.12`).
`go.mod` pins grpc-go 1.80.0, which declares `go 1.24.0`, and `run.sh` sets
`GOTOOLCHAIN=local`.

protoc: there is no `protoc` in the container. `python -m grpc_tools.protoc`
(libprotoc 35.1) drove the Go plugins through `--plugin=` without trouble.
First attempt at pinning `protobuf==6.33.2` failed to resolve against
grpcio-tools 1.86.1, which needs protobuf 7.

## 19. A service that is generated but not served

Both generators emit a client for every service in the proto directory,
whether or not the server registers it. Before Track A's M3 was merged in,
`Transactions.Exec` was such a service:

```text
Python probe: UNIMPLEMENTED ''
Go probe:     Unimplemented ""
```

This is what PLAN.md says should happen for an unregistered service. The
message is empty and there is no `ErrorInfo`, so a caller cannot tell "not
built yet" from "wrong server".

With M3 merged, the same Python probe reaches the handler:

```text
INVALID_ARGUMENT 'commands must not be empty'   ErrorInfo: reason NO_COMMANDS, domain redis-tower
```

So no service in the current tree shows the empty status. It applies to
the next proto that lands before its implementation. The Go probe was not
repeated on the merged tree.

## 20. Setting up data needed `Eval`

The slice has no `Hset`, `Zadd`, `Del` or `XGROUP CREATE`, and the clients
may use only the generated surface, so the scenario does all four through
`Scripting.Eval`. That is the escape hatch working as designed, and it also
shows how quickly a real caller would fall back to untyped calls: five of
the scenario's `Eval` calls are setup or checks (`DEL`, `PTTL`, `HSET`,
`ZADD`, `XGROUP CREATE`), against one that is the step under test.

## Requests for lead-owned files

| File | Request |
|---|---|
| `proto/redistower/v1/*.proto` | Add `option go_package` (entry 16). |
| `PLAN.md` | Mark M5 done. Consider a convention note: match on `ErrorInfo.reason`, not on status code names, because the names differ by runtime (entry 10). |
| `src/` (tonic fallback) | Optional, and not needed by any service in the current tree: an `ErrorInfo` on `UNIMPLEMENTED` for services that are defined but not registered (entry 19). |

## Not done

- `grpc.aio` (Python async).
- TLS, authentication metadata, Unix socket targets.
- The slow-subscriber path (`RESOURCE_EXHAUSTED` / `SLOW_SUBSCRIBER`).
- Any third language. Node is installed and would be the next one.
- Re-testing lead finding 1 (`redis.v1` against redis-py).
