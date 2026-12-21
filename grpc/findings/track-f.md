# Findings: generating the protos (M7, stretch)

`tools/protogen.py` reads `COMMAND DOCS` from a Redis server and writes
protos by rules that need no knowledge of what a command means.
`tools/generated/string.proto` is its output for the `string` group. Nothing
it writes is part of the build.

Evidence is a run of the generator against Redis 7.0.15 unless it says
otherwise. "Hand-written" means the protos of tracks A and B.

| # | Finding | Kind |
|---|---|---|
| 1 | A request for every command can be generated: 351 RPCs, all accepted by `protoc` | measured |
| 2 | No reply can be generated: the metadata describes 0 of 351 | measured |
| 3 | Of 12 hand-written requests, 2 come out identical and 2 more differ by one name | compared |
| 4 | An option that changes the reply type comes out as a `bool` in the request | contract |
| 5 | The generated request lets a caller send what the hand-written one cannot express | contract |
| 6 | Units and spellings of one idea stay separate | contract |
| 7 | Streaming and connection state are not in the metadata | contract |
| 8 | The metadata's types are coarser than the wire's | contract |
| 9 | Argument names are placeholders for values, not roles | naming |
| 10 | Group names are not service names | naming |
| 11 | Deprecation carries over at no cost | worked as hoped |
| 12 | Redis 7.2 source describes replies, in a form that still needs a person | read, not tried |
| 13 | Not built, not tried | scope |

## 1. A request for every command can be generated

```
commands and subcommands              351
  no arguments                         75
  scalars and tokens only             193
  needed an enum, oneof or message     83
enums generated                        64
oneofs generated                       20
  of which one member is required      15
nested messages generated              62
```

All 16 groups compile with the `protoc` that the build vendors (libprotoc
36.2): 5435 lines, 351 RPCs, 764 messages. The rules are the docstring of
the script.

268 of 351 requests (76%) are empty or flat. The 83 that need structure are
where the rules had to make a choice: a choice between bare tokens became an
enum, any other choice a `oneof`, a block a nested message.

## 2. No reply can be generated

`COMMAND DOCS` on 7.0.15 has these keys per command: `summary`, `since`,
`group`, `complexity`, `doc_flags`, `deprecated_since`, `replaced_by`,
`arguments`, `history`, `subcommands`. None describes the reply. Every
generated response is therefore the dynamic `Value`:

```proto
message GetResponse {
  // The server's metadata does not describe replies.
  redistower.v1.Value reply = 1;
}
```

Track A's protos give six of their seven unary RPCs a typed reply
(`optional bytes value`, `bool applied`, `repeated HashField fields`, and so
on). `Eval` is the seventh, and its reply is `Value` by hand too. Typed
replies were the first aim of the spike, and they are the half a generator
cannot reach from this metadata.

## 3. Twelve requests compared

The hand-written RPCs that have a Redis command of the same name:

| RPC | Generated request | Hand-written request | Difference |
|---|---|---|---|
| `Get` | `bytes key` | the same | none |
| `Hgetall` | `bytes key` | the same | none |
| `Mget` | `repeated bytes key` | `repeated bytes keys` | a plural |
| `Publish` | `channel`, `message` | `channel`, `payload` | one name |
| `Set` | `SetCondition {NX, XX}`, `bool get`, `oneof expiration` of five | `SetCondition {IF_ABSENT, IF_EXISTS}`, `Duration ttl` | shape (4, 6) |
| `Zrange` | `bytes start`, `bytes stop`, `sortby`, `rev`, `LIMIT`, `bool withscores` | `sint64 start`, `sint64 stop`, and a second RPC for scores | shape (4, 8) |
| `Eval` | `bytes script`, `int64 numkeys`, `key`, `arg` | `string script`, `keys`, `args` | shape (5, 8) |
| `Xadd` | `nomkstream`, `trim`, `oneof id_or_auto`, `field_value` | `key`, `fields` | hand-written is a subset |
| `Scan` | unary, `int64 cursor`, `pattern`, `count`, `type` | server stream, no cursor | kind (7) |
| `Subscribe` | unary, `repeated bytes channel` | server stream, channels and patterns | kind (7) |
| `Xreadgroup` | unary, `BLOCK` milliseconds, parallel `key` and `id` lists | two-way stream with acknowledgements | kind (7) |
| `Exec` | empty, beside `Multi`, `Watch`, `Discard`, `Unwatch` | one request with `commands` and `conditions` | kind (7) |

Two identical, two a name apart, four a different shape, four a different
kind of call. The four that match are all in the flat 76% of finding 1.
`ZrangeWithScores` has no generated counterpart at all.

## 4. An option that changes the reply type is a `bool`

```proto
message SetRequest {
  ...
  bool get = 4;          // reply becomes the old value instead of OK
}
message ZrangeRequest {
  ...
  bool withscores = 7;   // reply becomes pairs instead of members
}
```

The metadata lists `GET` and `WITHSCORES` as optional tokens like any other.
Nothing marks them as selecting a different reply. By hand, `WITHSCORES`
became a second RPC and `GET` was left out; that is the one-reply-type-per-RPC
rule, and it cannot be applied by a rule that only sees arguments.

A floor for how often this happens: 26 tokens in 16 commands are named
`WITH...` (`WITHSCORES` 8, `WITHCOORD` 5, `WITHDIST` 5, `WITHHASH` 5, and
four others). `GET` on `SET`, and the optional `count` of `SPOP` and `LPOP`
(one element becomes a list), are further cases that no name gives away.

## 5. The generated request can be wrong where the hand-written one cannot

| Generated | What a caller can now send | By hand |
|---|---|---|
| `EvalRequest { int64 numkeys; repeated bytes key; ... }` | a count that disagrees with the list | the handler counts `keys` |
| `XreadgroupStreams { repeated bytes key; repeated bytes id; }` | two lists of different lengths | one list of streams |
| `oneof id_or_auto { bool auto_id; bytes id; }` | `auto_id: false`, which means nothing | no field; the ID is always generated |
| 15 required choices | none of the members | proto3 cannot require one either |

`numkeys` is in 18 commands. Each of these is a constraint between
arguments, and the metadata has no place for one.

## 6. Units and spellings of one idea stay separate

```proto
oneof expiration {
  int64 seconds = 5;                 // token EX
  int64 milliseconds = 6;            // token PX
  int64 unix_time_seconds = 7;       // token EXAT
  int64 unix_time_milliseconds = 8;  // token PXAT
  bool keepttl = 9;                  // token KEEPTTL
}
```

Hand-written: `google.protobuf.Duration ttl`. That is narrower (no absolute
time, no `KEEPTTL`) and it is one unit. The generator has no way to know
that `EX` and `PX` are one quantity.

The same holds between commands. The `string` group generates 22 RPCs, and
among them `Setex`, `Psetex` and `Setnx` are `Set` with one option each. Only
`Getset` and `Substr` are marked deprecated in 7.0.15, so the metadata would
not have removed the other three.

## 7. Streaming and connection state are not in the metadata

`COMMAND DOCS` describes arguments. It does not say that `SUBSCRIBE` changes
what the connection is for, that `XREADGROUP ... BLOCK` waits, that `SCAN` is
one page of a loop, or that `WATCH`, `MULTI` and `EXEC` only mean something
together on one connection. All of them generate as unary calls:

```proto
rpc Subscribe(SubscribeRequest) returns (SubscribeResponse);
rpc Watch(WatchRequest) returns (WatchResponse);
rpc Multi(MultiRequest) returns (MultiResponse);
rpc Exec(ExecRequest) returns (ExecResponse);   // ExecRequest is empty
```

Over gRPC these four are not merely untyped, they are unusable: two calls on
one channel do not share a Redis connection. Every streaming RPC and the
`Exec` batch (D6, D7) came from decisions about the call, not the command.

`COMMAND INFO` does carry flags that point at these commands (`pubsub` on
`SUBSCRIBE`, `blocking` on `XREADGROUP`, `readonly` on `GET` and `SCAN`,
seen here for five commands). They say that a command is special, not what
shape of call it should be.

## 8. The metadata's types are coarser than the wire's

| Metadata | Generated | By hand | Why by hand |
|---|---|---|---|
| `string` for a script | `bytes script` | `string script` | Lua source is text |
| `string` for a stream ID | `bytes id` | `string id` | an ID is ASCII, `1526919030474-55` |
| `string` for `ZRANGE` bounds | `bytes start` | `sint64 start` | by hand only the index form exists |
| `integer` | `int64` everywhere | `sint64`, `uint32`, `uint64` | sign and range are not in the metadata |

`bytes start` is the generator being right about Redis: with `BYSCORE` or
`BYLEX` a bound is `(1.5` or `[a`. The hand-written `Zrange` is typed
because it carries one of the command's three modes.

## 9. Argument names are placeholders for values, not roles

| Count | What | Example |
|---|---|---|
| 109 | repeated fields named in the singular | `repeated bytes key`, `repeated bytes arg` |
| 21 | names that are a keyword in a common target language | `end` 7, `where` 5, `async` 4, `function` 2, `operator` 2, `type` 1 |
| 14 | names used twice in one message | `ip_port` for `ADDR`, `ip_port_2` for `LADDR` in `CLIENT KILL` |
| 4 | names that are not identifiers | `ip:port` 3, `yes/no` 1 |

The role is in the token (`ADDR`, `LADDR`, `SKIPME`) and the name is what
the documentation prints after it. Naming by token instead fixes
`CLIENT KILL` and makes `SET` worse (`ex`, `px`, `exat`, `pxat`). Keywords
are flagged in the output, not renamed.

Nested types take their parent's name, which is correct and unpleasant:
`ClientKillFilterNewFormatNormalMasterSlavePubsub`.

## 10. Group names are not service names

| Group | Generated service | Hand-written service |
|---|---|---|
| `string` | `String` | `Strings` |
| `hash` | `Hash` | `Hashes` |
| `sorted-set` | `SortedSet` | `SortedSets` |
| `generic` | `Generic` | `Keys` |
| `stream` | `Stream` | `Streams` |
| `pubsub` | `Pubsub` | `PubSub` |
| `scripting` | `Scripting` | `Scripting` |
| `transactions` | `Transactions` | `Transactions` |

Six of eight need a table. `String` is also a type name in Java, Rust and
JavaScript.

## 11. Deprecation carries over at no cost

```proto
// GETSET: Set the string value of a key and return its old value
// Deprecated since 6.2.0. Use SET with the GET argument.
rpc Getset(GetsetRequest) returns (GetsetResponse) {
  option deprecated = true;
}
```

17 commands and one argument (`ip:port` in the old form of `CLIENT KILL`).
This is the one place where the metadata gave the contract something the
hand-written protos do not have.

## 12. Redis 7.2 source describes replies

Read through a web fetch, one file on each branch, not compiled or run:
`src/commands/set.json` on the `7.2` branch of redis/redis has a
`reply_schema` key, and the same file on the `7.0` branch does not. The 7.2
schema for `SET` is an `anyOf` of four cases:

| Case | Type | Description in the schema |
|---|---|---|
| 1 | null | `GET` not given: aborted by `NX` or `XX` |
| 2 | the constant `OK` | `GET` not given: the key was set |
| 3 | null | `GET` given: the key did not exist |
| 4 | string | `GET` given: the previous value |

So a generator fed this would know that `SET` replies with null, `OK` or a
string. It would not know which argument selects which case, because that is
in the description text. Turning the four cases into `bool applied` (cases 1
and 2) and a separate reply for `GET` (cases 3 and 4) is finding 4 again.

Not checked: whether a 7.2 or later server returns the schema from
`COMMAND DOCS`, and what the schemas of other commands look like.

## 13. Not built, not tried

| Item | State |
|---|---|
| A generator that reads `reply_schema` | not built |
| `idempotency_level = NO_SIDE_EFFECTS` from the `readonly` flag of `COMMAND INFO` | not built; the flag was seen on `GET` and `SCAN` |
| Generated protos compiled into the crate, or handlers generated for them | not built |
| A check that reports which arguments a hand-written request leaves out | not built; the table in finding 3 was made by reading |
| Redis 7.2, 8, or modules | not run; 7.0.15 only |
| The generated output in a target language | `protoc` descriptor output only; no Python, Go or Rust code was generated from it |

## What this says about the approach

| Question | Answer from this track |
|---|---|
| Can the contract be generated? | The requests of flat commands, yes. Replies, streams and transactions, no. |
| What did the hand-work buy? | Typed replies, one reply type per RPC, one unit per quantity, calls shaped for streaming. Those are the aims of the spike. |
| Is the generator useful anyway? | As a first draft of a request and as a list of what a hand-written request leaves out. |

## Needed elsewhere

Nothing. No change to redis-tower or resp-rs came out of this track.
