//! Typed replies and statuses, written as RESP2 frames.

use bytes::Bytes;
use redis_tower::Frame;
use tonic::Status;
use tonic_types::StatusExt;

use crate::DOMAIN_REDIS;
use crate::pb::exec_reply::Reply as Shaped;
use crate::pb::value::Kind as ValueKind;
use crate::pb::{ErrorValue, Value};

pub(super) fn ok() -> Frame {
    Frame::SimpleString(Bytes::from_static(b"OK"))
}

pub(super) fn queued() -> Frame {
    Frame::SimpleString(Bytes::from_static(b"QUEUED"))
}

pub(super) fn error(line: impl Into<String>) -> Frame {
    Frame::Error(Bytes::from(line.into()))
}

fn bulk(data: Bytes) -> Frame {
    Frame::BulkString(Some(data))
}

fn optional(data: Option<Bytes>) -> Frame {
    Frame::BulkString(data)
}

/// The `ErrorInfo` reason of a status, if it carries one.
pub(super) fn reason(status: &Status) -> Option<String> {
    status.get_details_error_info().map(|info| info.reason)
}

/// A failed call as a RESP error line.
///
/// An error Redis raised crossed the contract with its whole line as the
/// status message, so the client gets back exactly what Redis said. Anything
/// raised on the way is an `ERR`.
pub(super) fn from_status(status: &Status) -> Frame {
    let from_redis = status
        .get_details_error_info()
        .is_some_and(|info| info.domain == DOMAIN_REDIS);
    if from_redis {
        error(status.message())
    } else {
        error(format!("ERR {}", status.message()))
    }
}

/// A typed reply in the shape RESP2 gives that command.
pub(super) fn from_shaped(shaped: Shaped) -> Frame {
    match shaped {
        Shaped::Get(reply) => optional(reply.value),
        // SET answers OK, or nil when NX or XX kept it from writing.
        Shaped::Set(reply) if reply.applied => ok(),
        Shaped::Set(_) => Frame::BulkString(None),
        Shaped::Mget(reply) => Frame::Array(Some(
            reply
                .values
                .into_iter()
                .map(|slot| optional(slot.value))
                .collect(),
        )),
        // RESP2 has no map: field, value, field, value.
        Shaped::Hgetall(reply) => Frame::Array(Some(
            reply
                .fields
                .into_iter()
                .flat_map(|entry| [bulk(entry.field), bulk(entry.value)])
                .collect(),
        )),
        Shaped::Zrange(reply) => Frame::Array(Some(reply.members.into_iter().map(bulk).collect())),
        // RESP2 has no double either: member, score as text, member, score.
        Shaped::ZrangeWithScores(reply) => Frame::Array(Some(
            reply
                .members
                .into_iter()
                .flat_map(|entry| [bulk(entry.member), bulk(score(entry.score))])
                .collect(),
        )),
        Shaped::Eval(reply) => match reply.result {
            Some(value) => from_value(value),
            None => Frame::BulkString(None),
        },
        Shaped::Error(ErrorValue { message, .. }) => error(message),
    }
}

/// A score as Redis prints it: the shortest text that reads back the same.
fn score(score: f64) -> Bytes {
    Bytes::from(score.to_string())
}

/// The dynamic `Value`, flattened to what RESP2 can say.
fn from_value(value: Value) -> Frame {
    match value.kind {
        None | Some(ValueKind::Null(_)) => Frame::BulkString(None),
        Some(ValueKind::Data(data)) => bulk(data),
        Some(ValueKind::Status(text)) => Frame::SimpleString(Bytes::from(text)),
        Some(ValueKind::Integer(number)) => Frame::Integer(number),
        Some(ValueKind::Double(number)) => bulk(score(number)),
        // Redis's own RESP2 spelling of a boolean: 1, or nil.
        Some(ValueKind::Boolean(true)) => Frame::Integer(1),
        Some(ValueKind::Boolean(false)) => Frame::BulkString(None),
        Some(ValueKind::BigNumber(digits)) => bulk(Bytes::from(digits)),
        Some(ValueKind::Array(list)) | Some(ValueKind::Set(list)) => {
            Frame::Array(Some(list.values.into_iter().map(from_value).collect()))
        }
        Some(ValueKind::Map(map)) => Frame::Array(Some(
            map.entries
                .into_iter()
                .flat_map(|entry| {
                    [
                        entry.key.map_or(Frame::BulkString(None), from_value),
                        entry.value.map_or(Frame::BulkString(None), from_value),
                    ]
                })
                .collect(),
        )),
        Some(ValueKind::Error(ErrorValue { message, .. })) => error(message),
    }
}
