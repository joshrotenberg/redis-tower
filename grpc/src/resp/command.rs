//! RESP commands, read into the typed requests of the contract.

use bytes::Bytes;
use redis_tower::Frame;

use super::reply;
use crate::pb::exec_command::Command as Kind;
use crate::pb::{
    EvalRequest, GetRequest, HgetallRequest, MgetRequest, SetCondition, SetRequest, ZrangeRequest,
    ZrangeWithScoresRequest,
};

/// What a command frame turned out to be.
pub(super) enum Parsed {
    /// A command of the contract, as the request message of its RPC.
    Typed(Kind),
    /// Answered by the listener itself, with this reply.
    Local(Frame),
    Multi,
    Exec,
    Discard,
    Watch(Vec<Bytes>),
    Unwatch,
    Quit,
}

/// Read one command. The error is the reply to send instead of running it.
pub(super) fn parse(frame: Frame) -> Result<Parsed, Frame> {
    let mut args = arguments(frame)?.into_iter();
    let name = args.next().ok_or_else(protocol_error)?;
    let name = String::from_utf8_lossy(&name).to_ascii_uppercase();
    let args: Vec<Bytes> = args.collect();

    Ok(match name.as_str() {
        "GET" => {
            let [key] = exactly(&name, args)?;
            Parsed::Typed(Kind::Get(GetRequest { key }))
        }
        "SET" => Parsed::Typed(Kind::Set(set(args)?)),
        "MGET" => {
            if args.is_empty() {
                return Err(arity(&name));
            }
            Parsed::Typed(Kind::Mget(MgetRequest { keys: args }))
        }
        "HGETALL" => {
            let [key] = exactly(&name, args)?;
            Parsed::Typed(Kind::Hgetall(HgetallRequest { key }))
        }
        "ZRANGE" => Parsed::Typed(zrange(args)?),
        "EVAL" => Parsed::Typed(Kind::Eval(eval(args)?)),

        "MULTI" => none(&name, args).map(|()| Parsed::Multi)?,
        "EXEC" => none(&name, args).map(|()| Parsed::Exec)?,
        "DISCARD" => none(&name, args).map(|()| Parsed::Discard)?,
        "UNWATCH" => none(&name, args).map(|()| Parsed::Unwatch)?,
        "WATCH" => {
            if args.is_empty() {
                return Err(arity(&name));
            }
            Parsed::Watch(args)
        }

        // What a client sends while connecting, answered here.
        "PING" => Parsed::Local(match args.into_iter().next() {
            Some(message) => Frame::BulkString(Some(message)),
            None => Frame::SimpleString(Bytes::from_static(b"PONG")),
        }),
        "HELLO" => Parsed::Local(hello(&args)),
        // SETNAME, SETINFO and the like: accepted and ignored.
        "CLIENT" => Parsed::Local(reply::ok()),
        // Nothing to describe: the client falls back to knowing no commands.
        "COMMAND" => Parsed::Local(Frame::Array(Some(Vec::new()))),
        "SELECT" => Parsed::Local(match args.first().map(Bytes::as_ref) {
            Some(b"0") => reply::ok(),
            _ => reply::error("ERR only database 0 is reachable through redistower.v1"),
        }),
        "QUIT" => Parsed::Quit,

        _ => {
            return Err(reply::error(format!(
                "ERR unknown command '{name}': it is not part of redistower.v1"
            )));
        }
    })
}

/// A command is an array of bulk strings. Anything else is refused.
fn arguments(frame: Frame) -> Result<Vec<Bytes>, Frame> {
    let Frame::Array(Some(items)) = frame else {
        return Err(protocol_error());
    };
    items
        .into_iter()
        .map(|item| match item {
            Frame::BulkString(Some(data)) => Ok(data),
            _ => Err(protocol_error()),
        })
        .collect()
}

fn protocol_error() -> Frame {
    reply::error("ERR Protocol error: a command is a non-empty array of bulk strings")
}

fn arity(name: &str) -> Frame {
    reply::error(format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_ascii_lowercase()
    ))
}

fn syntax() -> Frame {
    reply::error("ERR syntax error")
}

fn not_an_integer() -> Frame {
    reply::error("ERR value is not an integer or out of range")
}

fn exactly<const N: usize>(name: &str, args: Vec<Bytes>) -> Result<[Bytes; N], Frame> {
    args.try_into().map_err(|_| arity(name))
}

fn none(name: &str, args: Vec<Bytes>) -> Result<(), Frame> {
    if args.is_empty() {
        Ok(())
    } else {
        Err(arity(name))
    }
}

fn integer(text: &[u8]) -> Result<i64, Frame> {
    std::str::from_utf8(text)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(not_an_integer)
}

/// `SET key value [NX | XX] [EX seconds | PX milliseconds]`.
///
/// The options the contract has. `GET`, `KEEPTTL`, `EXAT` and `PXAT` are
/// refused by name instead of being dropped.
fn set(args: Vec<Bytes>) -> Result<SetRequest, Frame> {
    let mut args = args.into_iter();
    let (Some(key), Some(value)) = (args.next(), args.next()) else {
        return Err(arity("SET"));
    };
    let mut request = SetRequest {
        key,
        value,
        ..Default::default()
    };
    let mut condition = None;
    while let Some(option) = args.next() {
        match option.to_ascii_uppercase().as_slice() {
            b"NX" if condition.is_none() => condition = Some(SetCondition::IfAbsent),
            b"XX" if condition.is_none() => condition = Some(SetCondition::IfExists),
            unit @ (b"EX" | b"PX") if request.ttl.is_none() => {
                let amount = integer(&args.next().ok_or_else(syntax)?)?;
                if amount <= 0 {
                    return Err(reply::error("ERR invalid expire time in 'set' command"));
                }
                request.ttl = Some(if unit == b"EX" {
                    prost_types::Duration {
                        seconds: amount,
                        nanos: 0,
                    }
                } else {
                    prost_types::Duration {
                        seconds: amount / 1_000,
                        // Below one second, so it fits.
                        nanos: i32::try_from(amount % 1_000).unwrap_or(0) * 1_000_000,
                    }
                });
            }
            b"GET" | b"KEEPTTL" | b"EXAT" | b"PXAT" => {
                return Err(reply::error(format!(
                    "ERR SET option {} is not part of redistower.v1",
                    String::from_utf8_lossy(&option).to_ascii_uppercase()
                )));
            }
            _ => return Err(syntax()),
        }
    }
    if let Some(condition) = condition {
        request.set_condition(condition);
    }
    Ok(request)
}

/// `ZRANGE key start stop [WITHSCORES]`, by rank only.
///
/// The one option decides which RPC this is, because it decides the reply
/// type.
fn zrange(args: Vec<Bytes>) -> Result<Kind, Frame> {
    let mut args = args.into_iter();
    let (Some(key), Some(start), Some(stop)) = (args.next(), args.next(), args.next()) else {
        return Err(arity("ZRANGE"));
    };
    let (start, stop) = (integer(&start)?, integer(&stop)?);
    let options: Vec<Bytes> = args.collect();
    match options.as_slice() {
        [] => Ok(Kind::Zrange(ZrangeRequest { key, start, stop })),
        [only] if only.eq_ignore_ascii_case(b"WITHSCORES") => {
            Ok(Kind::ZrangeWithScores(ZrangeWithScoresRequest {
                key,
                start,
                stop,
            }))
        }
        _ => Err(reply::error(
            "ERR ZRANGE options other than WITHSCORES are not part of redistower.v1",
        )),
    }
}

/// `EVAL script numkeys [key ...] [arg ...]`.
fn eval(args: Vec<Bytes>) -> Result<EvalRequest, Frame> {
    let mut args = args.into_iter();
    let (Some(script), Some(numkeys)) = (args.next(), args.next()) else {
        return Err(arity("EVAL"));
    };
    let script = String::from_utf8(script.to_vec())
        .map_err(|_| reply::error("ERR the script must be UTF-8 to cross redistower.v1"))?;
    let numkeys = usize::try_from(integer(&numkeys)?)
        .map_err(|_| reply::error("ERR Number of keys can't be negative"))?;
    let mut rest: Vec<Bytes> = args.collect();
    if numkeys > rest.len() {
        return Err(reply::error(
            "ERR Number of keys can't be greater than number of args",
        ));
    }
    let args = rest.split_off(numkeys);
    Ok(EvalRequest {
        script,
        keys: rest,
        args,
    })
}

/// `HELLO [protover]`. This listener speaks RESP2 only.
fn hello(args: &[Bytes]) -> Frame {
    match args.first().map(Bytes::as_ref) {
        None | Some(b"2") => {
            let text =
                |text: &'static str| Frame::BulkString(Some(Bytes::from_static(text.as_bytes())));
            Frame::Array(Some(vec![
                text("server"),
                text("redis-tower-grpc"),
                text("proto"),
                Frame::Integer(2),
                text("mode"),
                text("standalone"),
            ]))
        }
        Some(_) => reply::error("NOPROTO this listener speaks RESP2 only"),
    }
}
