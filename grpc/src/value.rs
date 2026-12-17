//! RESP frame to the dynamic [`Value`] message.
//!
//! Only commands whose reply shape cannot be fixed statically use this: EVAL,
//! and the replies inside a transaction.

use redis_tower::Frame;
use tonic::Status;

use crate::pb::value::Kind;
use crate::pb::{ErrorValue, Null, Value, ValueEntry, ValueList, ValueMap};

/// Convert a complete reply frame into a [`Value`].
///
/// RESP2 and RESP3 spell absence three ways (`$-1`, `*-1` and `_`); all three
/// become [`Kind::Null`]. Fails with `INTERNAL` for a frame that is a piece of
/// a streamed reply, which redis-tower never hands to a command.
pub fn value_from_frame(frame: Frame) -> Result<Value, Status> {
    let kind = match frame {
        Frame::Null | Frame::BulkString(None) | Frame::Array(None) => Kind::Null(Null {}),
        Frame::BulkString(Some(data)) | Frame::VerbatimString(_, data) => Kind::Data(data),
        Frame::StreamedString(chunks) => Kind::Data(chunks.concat().into()),
        Frame::SimpleString(text) => Kind::Status(lossy(&text)),
        Frame::Integer(number) => Kind::Integer(number),
        Frame::Double(number) => Kind::Double(number),
        Frame::SpecialFloat(text) => Kind::Double(special_float(&text)?),
        Frame::Boolean(flag) => Kind::Boolean(flag),
        Frame::BigNumber(digits) => Kind::BigNumber(lossy(&digits)),
        Frame::Array(Some(items))
        | Frame::Push(items)
        | Frame::StreamedArray(items)
        | Frame::StreamedPush(items) => Kind::Array(list(items)?),
        Frame::Set(items) | Frame::StreamedSet(items) => Kind::Set(list(items)?),
        Frame::Map(pairs)
        | Frame::Attribute(pairs)
        | Frame::StreamedMap(pairs)
        | Frame::StreamedAttribute(pairs) => Kind::Map(map(pairs)?),
        Frame::Error(line) | Frame::BlobError(line) => Kind::Error(error_value(&line)),
        Frame::StreamedStringHeader
        | Frame::StreamedBlobErrorHeader
        | Frame::StreamedVerbatimStringHeader
        | Frame::StreamedArrayHeader
        | Frame::StreamedSetHeader
        | Frame::StreamedMapHeader
        | Frame::StreamedAttributeHeader
        | Frame::StreamedPushHeader
        | Frame::StreamedStringChunk(_)
        | Frame::StreamTerminator => {
            return Err(Status::internal("reply contained a partial streamed frame"));
        }
    };
    Ok(Value { kind: Some(kind) })
}

fn list(items: Vec<Frame>) -> Result<ValueList, Status> {
    let values = items
        .into_iter()
        .map(value_from_frame)
        .collect::<Result<_, _>>()?;
    Ok(ValueList { values })
}

fn map(pairs: Vec<(Frame, Frame)>) -> Result<ValueMap, Status> {
    let entries = pairs
        .into_iter()
        .map(|(key, value)| {
            Ok(ValueEntry {
                key: Some(value_from_frame(key)?),
                value: Some(value_from_frame(value)?),
            })
        })
        .collect::<Result<_, Status>>()?;
    Ok(ValueMap { entries })
}

/// Split an error line into its leading word and the whole line.
fn error_value(line: &[u8]) -> ErrorValue {
    let message = lossy(line);
    let prefix = message
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .to_owned();
    ErrorValue { prefix, message }
}

/// The three doubles RESP3 writes as words.
fn special_float(text: &[u8]) -> Result<f64, Status> {
    match text {
        b"inf" | b"+inf" => Ok(f64::INFINITY),
        b"-inf" => Ok(f64::NEG_INFINITY),
        b"nan" | b"-nan" => Ok(f64::NAN),
        _ => Err(Status::internal("reply contained an unknown special float")),
    }
}

fn lossy(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn kind(frame: Frame) -> Kind {
        value_from_frame(frame).unwrap().kind.unwrap()
    }

    #[test]
    fn every_spelling_of_absence_is_null() {
        for frame in [Frame::Null, Frame::BulkString(None), Frame::Array(None)] {
            assert_eq!(kind(frame), Kind::Null(Null {}));
        }
    }

    #[test]
    fn scalars_keep_their_type() {
        assert_eq!(
            kind(Frame::BulkString(Some(Bytes::from_static(b"\x00\xff")))),
            Kind::Data(Bytes::from_static(b"\x00\xff"))
        );
        assert_eq!(
            kind(Frame::VerbatimString(
                Bytes::from_static(b"txt"),
                Bytes::from_static(b"hello")
            )),
            Kind::Data(Bytes::from_static(b"hello"))
        );
        assert_eq!(
            kind(Frame::SimpleString(Bytes::from_static(b"OK"))),
            Kind::Status("OK".into())
        );
        assert_eq!(kind(Frame::Integer(-7)), Kind::Integer(-7));
        assert_eq!(kind(Frame::Double(1.5)), Kind::Double(1.5));
        assert_eq!(kind(Frame::Boolean(true)), Kind::Boolean(true));
        assert_eq!(
            kind(Frame::BigNumber(Bytes::from_static(
                b"12345678901234567890"
            ))),
            Kind::BigNumber("12345678901234567890".into())
        );
    }

    #[test]
    fn special_floats_become_doubles() {
        assert_eq!(
            kind(Frame::SpecialFloat(Bytes::from_static(b"inf"))),
            Kind::Double(f64::INFINITY)
        );
        assert_eq!(
            kind(Frame::SpecialFloat(Bytes::from_static(b"-inf"))),
            Kind::Double(f64::NEG_INFINITY)
        );
        let Kind::Double(nan) = kind(Frame::SpecialFloat(Bytes::from_static(b"nan"))) else {
            panic!("nan is a double");
        };
        assert!(nan.is_nan());
        assert!(value_from_frame(Frame::SpecialFloat(Bytes::from_static(b"huge"))).is_err());
    }

    #[test]
    fn aggregates_nest() {
        let frame = Frame::Array(Some(vec![
            Frame::Integer(1),
            Frame::Set(vec![Frame::Boolean(false)]),
            Frame::Map(vec![(
                Frame::SimpleString(Bytes::from_static(b"k")),
                Frame::Null,
            )]),
        ]));
        let Kind::Array(ValueList { values }) = kind(frame) else {
            panic!("an array");
        };
        assert_eq!(values[0].kind, Some(Kind::Integer(1)));
        let Some(Kind::Set(ValueList { values: members })) = &values[1].kind else {
            panic!("a set");
        };
        assert_eq!(members[0].kind, Some(Kind::Boolean(false)));
        let Some(Kind::Map(ValueMap { entries })) = &values[2].kind else {
            panic!("a map");
        };
        assert_eq!(
            entries[0].key.as_ref().unwrap().kind,
            Some(Kind::Status("k".into()))
        );
        assert_eq!(
            entries[0].value.as_ref().unwrap().kind,
            Some(Kind::Null(Null {}))
        );
    }

    #[test]
    fn a_nested_error_keeps_its_prefix() {
        assert_eq!(
            kind(Frame::Error(Bytes::from_static(b"MYERR it broke"))),
            Kind::Error(ErrorValue {
                prefix: "MYERR".into(),
                message: "MYERR it broke".into(),
            })
        );
    }

    #[test]
    fn a_partial_streamed_frame_is_internal() {
        let status = value_from_frame(Frame::StreamedArrayHeader).unwrap_err();
        assert_eq!(status.code(), tonic::Code::Internal);
    }
}
