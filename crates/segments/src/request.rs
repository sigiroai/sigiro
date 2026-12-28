//! Export requests, read in place down to their spans or log records.
//!
//! prost copies every string of a request into its own allocation, and telemetry is mostly short
//! strings: that was half the cost of ingesting it. [`decode_request`] finds the records without
//! decoding them, and [`decode_attribute`] borrows what they hold. The rare or small parts
//! (resources, scopes, nested values) are left to prost.
//!
//! Records prost decoded become the same borrowed types, so both ways share everything after this.

use prost::Message;

use crate::attributes::ValueRef;
use crate::otel_proto::tonic::common::v1::{AnyValue, InstrumentationScope};
use crate::otel_proto::tonic::resource::v1::Resource;
use crate::wire::{Field, Fields, Refused, text};

/// The spans, log records or metrics of one scope, still encoded.
pub(crate) struct ScopeRecords<'a> {
    pub(crate) scope: Option<InstrumentationScope>,
    pub(crate) records: Vec<&'a [u8]>,
}

pub(crate) struct ResourceRecords<'a> {
    pub(crate) resource: Option<Resource>,
    pub(crate) scopes: Vec<ScopeRecords<'a>>,
}

/// Split an export request into its records. Traces, logs and metrics nest them the same way.
pub(crate) fn decode_request(request: &[u8]) -> Result<Vec<ResourceRecords<'_>>, Refused> {
    let mut out = Vec::new();
    for field in Fields(request) {
        match field? {
            (1, Field::Bytes(message)) => {
                let (resource, scopes) = decode_group(message)?;
                let scopes = scopes
                    .into_iter()
                    .map(|message| {
                        let (scope, records) = decode_group(message)?;
                        Ok(ScopeRecords { scope, records })
                    })
                    .collect::<Result<_, Refused>>()?;
                out.push(ResourceRecords { resource, scopes });
            }
            (1, _) => return Err(Refused),
            _ => {}
        }
    }
    Ok(out)
}

/// `ResourceSpans`, `ScopeSpans` and the like have one shape: who sent the items, the items, and
/// a schema URL.
fn decode_group<M: Message + Default>(message: &[u8]) -> Result<(Option<M>, Vec<&[u8]>), Refused> {
    let mut sender = None;
    let mut items = Vec::new();
    for field in Fields(message) {
        match field? {
            (1, Field::Bytes(message)) if sender.is_none() => sender = Some(by_prost(message)?),
            (2, Field::Bytes(item)) => items.push(item),
            (3, Field::Bytes(schema_url)) => {
                text(schema_url)?;
            }
            (1..=3, _) => return Err(Refused),
            _ => {}
        }
    }
    Ok((sender, items))
}

pub(crate) fn by_prost<M: Message + Default>(message: &[u8]) -> Result<M, Refused> {
    M::decode(message).map_err(|_| Refused)
}

/// Inlined because it runs for every attribute: as a call it cost spans and logs up to a tenth.
#[inline(always)]
pub(crate) fn decode_attribute(message: &[u8]) -> Result<(&str, Option<ValueRef<'_>>), Refused> {
    let (mut key, mut value) = ("", None);
    for field in Fields(message) {
        match field? {
            (1, Field::Bytes(name)) => key = text(name)?,
            (2, Field::Bytes(message)) if value.is_none() => value = Some(decode_value(message)?),
            (3, Field::Varint(_)) => {}
            (1..=3, _) => return Err(Refused),
            _ => {}
        }
    }
    Ok((key, value.flatten()))
}

#[inline(always)]
pub(crate) fn decode_value(message: &[u8]) -> Result<Option<ValueRef<'_>>, Refused> {
    let mut value = None;
    for field in Fields(message) {
        value = match field? {
            (1, Field::Bytes(string)) => Some(ValueRef::Str(text(string)?)),
            (2, Field::Varint(bool)) => Some(ValueRef::Bool(bool != 0)),
            (3, Field::Varint(int)) => Some(ValueRef::Int(int as i64)),
            (4, Field::Fixed64(bits)) => ValueRef::double(f64::from_bits(bits)),
            (5 | 6, Field::Bytes(_)) => {
                let nested = ValueRef::nested(by_prost::<AnyValue>(message)?);
                return nested.ok_or(Refused).map(Some);
            }
            (7, Field::Bytes(bytes)) => Some(ValueRef::Bytes(bytes)),
            (8, Field::Varint(index)) => Some(ValueRef::Int(i64::from(index as i32))),
            (1..=8, _) => return Err(Refused),
            _ => value,
        };
    }
    Ok(value)
}
