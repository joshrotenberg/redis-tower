# 1. Bound RESP3 replies before discarding metadata or assembling streams

Date: 2026-12-20

## Status

Proposed

## Context

[Issue 705](https://github.com/joshrotenberg/redis-tower/issues/705) asks how
a client can support attributes and streams without shifting replies. The
[RESP specification](https://redis.io/docs/latest/develop/reference/protocol-spec/)
defines attributes as metadata for the next value. It also defines chunked
bulk strings and terminated arrays, maps and sets. A request consumes one
logical reply, regardless of the number of wire tokens.

### Dependency audit

We checked [resp-rs 0.1.8](https://docs.rs/resp-rs/0.1.8/src/resp_rs/resp3.rs.html)
using literal bytes independent of its encoder. This is the version resolved
for this audit. The workspace accepts compatible 0.1 releases. Each line
below ends with CRLF, including the last line.

| Input, one space between lines | Observed result |
|---|---|
| `\|0 +OK` | Both parsers return an empty attribute with the OK reply still unread. |
| `$? ;1 x ;0` | `parse_frame` returns only the header. `parse_streaming_sequence` reports incomplete input, or invalid format if followed immediately by `+NEXT`. |
| `*? ~? :1 . . +NEXT` | The sequence parser places the set header and integer directly in the array and leaves the outer terminator unread. |
| `%? +k :1 . +NEXT` | The sequence parser returns one pair and leaves the next reply intact. |

In `src/resp3.rs`, the zero-length branch of `parse_blob_bounds` (lines
423-438) requires a second CRLF. `parse_streamed_chunk` uses it at lines
644-663. Encoding a one-chunk string with `frame_to_bytes` ends in
`;0\r\n\r\n` (lines 1138-1150). The specification ends the string at
`;0\r\n`. The array, set and map encoders emit the expected period line,
but the sequence parser reads individual child tokens (lines 864-928).
An encoder round trip would miss the string discrepancy. Recheck these
fixtures on dependency updates.

## Decision

Keep the [current rejection table](../../docs/PROTOCOL-TESTING.md#frame-disposition)
until separate implementation changes pass the gates below. Preserve the
public `Frame` enum, `RespLimits` shape and typed command return types.

### Attributes and routing

1. Preflight one logical value. At every value position, including map
   keys, values and push elements, consume zero or more fixed attribute maps
   followed by exactly one value. Validate each map recursively and discard
   its metadata for typed commands. Empty and repeated prefixes do not
   advance the parent's child count. A prefix before a terminator is invalid.
2. Keep prefix state local to the position in the current reply. An
   attributed top-level push routes to the push receiver and consumes no
   command slot. Metadata before that push belongs only to the push. A push
   inside a fixed aggregate remains a nested value under the existing codec
   contract. A parser must never remove a nested value as an unsolicited
   top-level message.
3. An attributed error completes exactly one command with that error.
   A cancelled multiplexed waiter still needs its whole reply drained.
   If draining fails, quarantine the transport and fail remaining waiters.
   Never hand a partially read socket to the pool. Incomplete input consumes
   no bytes. EOF during a prefix or stream is a protocol failure.
4. Existing raw frame consumers would see the same normalized value as typed
   consumers. Metadata loss is deliberate and must be documented before
   enabling this path. Defer exposing metadata to a separately reviewed,
   opt-in raw API. Adding variants to an exhaustive enum or required public
   fields would require a breaking release.

### Bounded assembly

Use an iterative scan with a checked byte cursor and a stack of aggregate
kinds, remaining counts or end markers, and map key/value parity. Count
attribute maps as levels while scanning their contents. Sibling prefixes
share a depth but all their bytes count. Apply the existing depth limit
and hard ceiling of 128. Charge every header, prefix, child, chunk, CRLF
and terminator to one `max_frame_size` budget. Check additions and pair-count
multiplication for overflow even when the configured byte limit is unlimited.
Reject impossible lengths before waiting for payload bytes.

| Encoding | Planned result |
|---|---|
| `$?` | Read decimal-length chunks as binary data. Stop at the first `;0\r\n` with no extra CRLF. Concatenate into one bulk string. |
| `*?`, `~?`, `%?` | Assemble ordinary arrays, sets and maps. A period line closes only the innermost streamed aggregate. Reject a map ending after a key. |
| `!?`, `=?`, `\|?`, `>?` | Continue rejecting these extensions. |
| Stray chunk, stray terminator, truncated payload or invalid delimiter | Fail the connection without searching for a later reply. |

Buffer only the bounded input and scan state before materialization. Never
reserve a peer-declared item count on incomplete input. Keep the public
`RespCodec` stateless with respect to partial frames and preserve its
`Copy` implementation. It must tolerate callers replacing the input buffer
between reads. In a connection-owned decoder, keep the cursor and stack
beside the codec and resume only while that decoder owns the same unread
bytes. Clear that state on completion, error or transport replacement.
Keep standalone streaming disabled if rescanning fragmented input would
permit excessive work. Removing `Copy` would require a breaking release.
Once complete, allocate
from proven lengths, normalize recursively and advance by exactly the
verified extent. Wire limits do not cap decoded heap overhead. Benchmark
many tiny chunks and fragmented aggregates before enabling assembly.

## Consequences

Today the public codec, raw commands and typed clients reject these replies.
Host-built `Frame::Attribute` values can still convert to a map through
`FromFrame`. That conversion says nothing about receiving metadata on the
wire. The boundary tests exercise this distinction.

Before enabling either feature, replace the corresponding rejection tests
with independent byte fixtures and property tests for all splits, mixed
nesting, empty values, exact and exceeded limits, truncation, cancellation,
push routing and a trailing pipeline reply. Compare normalized results with
fixed encodings through typed commands, raw frames and downstream value
conversion. Retain rejection coverage for every unsupported form. Land
attribute handling and stream assembly independently.
