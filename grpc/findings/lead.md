# Findings: lead (M0)

Each entry is something the spike learned that was not obvious going in.

## 1. The `redis` namespace is already taken

The first proto package was `redis.v1`. Python stubs generated from it live in
a `redis/v1/` directory, and with redis-py installed they cannot be imported:

```text
import redis -> redis/__init__.py            (redis-py wins)
from redis.v1 import strings_pb2
ModuleNotFoundError: No module named 'redis.v1'
```

Verified with grpcio 1.86.1 and redis-py in one virtualenv. The package is now
`redistower.v1`. Ruby is likely to have the same problem with redis-rb's
`Redis` class, but that was not tested.

An interface that is "the same everywhere" has to pick a name no incumbent
client owns in any language.

## 2. Command names have no mechanical word boundaries

`MGET`, `HGETALL` and `ZRANGE` are single tokens. Existing clients disagree on
where the words are: `mget` and `hgetall` in redis-py, `MGet` and `HGetAll` in
go-redis, `hgetAll` in Jedis. A generator cannot know that `HGETALL` is
H + GET + ALL without a hand-written table.

The rule adopted is "one Redis token is one word": `Mget`, `Hgetall`. tonic
then generates `client.mget(..)`; `MGet` would have produced `client.m_get(..)`.

## 3. proto3 runs out of expressiveness on the first three commands

| Command | Problem | Shape used |
|---|---|---|
| MGET | An element of a `repeated` field cannot be optional | `repeated OptionalBytes` |
| HGETALL | A `map` key cannot be `bytes`, and hash fields are binary | `repeated HashField` |
| SCAN | `match` and `type` are keywords in target languages | `pattern`, `type_filter` |

None of these is a blocker. Each is a place where the generated client is less
natural than a hand-written one.

## 4. redis-tower had already met the overloaded nil

`Set` returns `Option<Bytes>`, where `None` means both "written, no previous
value requested" and "condition not met". redis-tower later added
`SetWithOutcome` to tell them apart. The gRPC `SetResponse { bool applied }`
maps to the outcome form, so M1 should build on `Set::with_outcome`.

## 5. `ERR` carries no class

Redis reports syntax errors, wrong arity and bad integers all under `ERR`,
distinguishable only by English text. They map to `UNKNOWN` with reason `ERR`.
Only errors with a specific first word (`WRONGTYPE`, `NOAUTH`, `OOM`, and so
on) get a meaningful status code.

## 6. WATCH cannot be a unary RPC

WATCH only means something when the caller reads between WATCH and EXEC. A
single `Exec(watch, commands)` call would watch and execute with nothing in
between. M3 has to choose a session stream on a dedicated connection or a
compare-and-set request; the latter is a redesign, not a transliteration.

## 7. Needed elsewhere, not made here

- redis-tower's `Set` builder has no `EXAT`, `PXAT` or `KEEPTTL`, so
  `SetRequest` carries a relative `ttl` only.
- `WithDeadline` takes a `tokio::time::Instant`. That is fine here, but it
  ties the deadline type to tokio for any other front end.
- redis-tower resolves `resp-rs` 0.1.8 while resp-rs is at 0.4.0, so the
  stricter parsing added in resp-rs 0.4 is not what this stack runs.
