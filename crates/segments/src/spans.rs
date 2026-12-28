//! A span that borrows from the request it came in.
//!
//! prost copies every string of a request into its own allocation, and ordinary spans are mostly
//! short strings: that was half the cost of ingesting them. [`decode_request`] reads spans and
//! their attributes in place, and leaves the rare or small parts (resources, scopes, events,
//! links, nested values) to prost. A span prost decoded becomes the same [`SpanRef`], so both
//! ways share everything after this.

use std::borrow::Cow;

use prost::Message;

use crate::attributes::{ValueRef, storable};
use crate::otel_proto::tonic::common::v1::{AnyValue, InstrumentationScope};
use crate::otel_proto::tonic::resource::v1::Resource;
use crate::otel_proto::tonic::trace::v1::{
    Span,
    span::{Event, Link},
};
use crate::wire::{Field, Fields, Refused, text};

#[derive(Default)]
pub(crate) struct SpanRef<'a> {
    pub(crate) trace_id: &'a [u8],
    pub(crate) span_id: &'a [u8],
    pub(crate) parent_span_id: &'a [u8],
    pub(crate) trace_state: &'a str,
    pub(crate) name: &'a str,
    pub(crate) kind: i32,
    pub(crate) start_time_unix_nano: u64,
    pub(crate) end_time_unix_nano: u64,
    pub(crate) status_code: i32,
    pub(crate) status_message: &'a str,
    /// In the order sent, without the ones JSON cannot hold.
    pub(crate) attributes: Vec<(&'a str, ValueRef<'a>)>,
    pub(crate) events: Cow<'a, [Event]>,
    pub(crate) links: Cow<'a, [Link]>,
    pub(crate) dropped_attributes_count: u32,
    pub(crate) dropped_events_count: u32,
    pub(crate) dropped_links_count: u32,
    pub(crate) flags: u32,
}

impl<'a> From<&'a Span> for SpanRef<'a> {
    fn from(span: &'a Span) -> Self {
        let status = span.status.as_ref();
        Self {
            trace_id: &span.trace_id,
            span_id: &span.span_id,
            parent_span_id: &span.parent_span_id,
            trace_state: &span.trace_state,
            name: &span.name,
            kind: span.kind,
            start_time_unix_nano: span.start_time_unix_nano,
            end_time_unix_nano: span.end_time_unix_nano,
            status_code: status.map_or(0, |s| s.code),
            status_message: status.map_or("", |s| &s.message),
            attributes: storable(&span.attributes).collect(),
            events: Cow::Borrowed(&span.events),
            links: Cow::Borrowed(&span.links),
            dropped_attributes_count: span.dropped_attributes_count,
            dropped_events_count: span.dropped_events_count,
            dropped_links_count: span.dropped_links_count,
            flags: span.flags,
        }
    }
}

/// The spans of one scope, still encoded.
pub(crate) struct ScopeSpans<'a> {
    pub(crate) scope: Option<InstrumentationScope>,
    pub(crate) spans: Vec<&'a [u8]>,
}

pub(crate) struct ResourceSpans<'a> {
    pub(crate) resource: Option<Resource>,
    pub(crate) scope_spans: Vec<ScopeSpans<'a>>,
}

/// Split an `ExportTraceServiceRequest` into its spans, for [`decode_span`].
pub(crate) fn decode_request(request: &[u8]) -> Result<Vec<ResourceSpans<'_>>, Refused> {
    let mut out = Vec::new();
    for field in Fields(request) {
        match field? {
            (1, Field::Bytes(message)) => {
                let (resource, scope_spans) = decode_group(message)?;
                let scope_spans = scope_spans
                    .into_iter()
                    .map(|message| {
                        let (scope, spans) = decode_group(message)?;
                        Ok(ScopeSpans { scope, spans })
                    })
                    .collect::<Result<_, Refused>>()?;
                out.push(ResourceSpans {
                    resource,
                    scope_spans,
                });
            }
            (1, _) => return Err(Refused),
            _ => {}
        }
    }
    Ok(out)
}

/// `ResourceSpans` and `ScopeSpans` have one shape: who sent the items, the items, a schema URL.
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

fn by_prost<M: Message + Default>(message: &[u8]) -> Result<M, Refused> {
    M::decode(message).map_err(|_| Refused)
}

/// A number of a narrower type is the low bits of its varint, as in prost.
pub(crate) fn decode_span(message: &[u8]) -> Result<SpanRef<'_>, Refused> {
    let mut span = SpanRef {
        attributes: Vec::with_capacity(16),
        ..Default::default()
    };
    let mut has_status = false;
    for field in Fields(message) {
        match field? {
            (1, Field::Bytes(id)) => span.trace_id = id,
            (2, Field::Bytes(id)) => span.span_id = id,
            (3, Field::Bytes(state)) => span.trace_state = text(state)?,
            (4, Field::Bytes(id)) => span.parent_span_id = id,
            (5, Field::Bytes(name)) => span.name = text(name)?,
            (6, Field::Varint(kind)) => span.kind = kind as i32,
            (7, Field::Fixed64(time)) => span.start_time_unix_nano = time,
            (8, Field::Fixed64(time)) => span.end_time_unix_nano = time,
            (9, Field::Bytes(attribute)) => {
                let (key, value) = decode_attribute(attribute)?;
                span.attributes.extend(value.map(|value| (key, value)));
            }
            (10, Field::Varint(count)) => span.dropped_attributes_count = count as u32,
            (11, Field::Bytes(event)) => span.events.to_mut().push(by_prost(event)?),
            (12, Field::Varint(count)) => span.dropped_events_count = count as u32,
            (13, Field::Bytes(link)) => span.links.to_mut().push(by_prost(link)?),
            (14, Field::Varint(count)) => span.dropped_links_count = count as u32,
            (15, Field::Bytes(status)) if !has_status => {
                has_status = true;
                (span.status_code, span.status_message) = decode_status(status)?;
            }
            (16, Field::Fixed32(flags)) => span.flags = flags,
            (1..=16, _) => return Err(Refused),
            _ => {}
        }
    }
    Ok(span)
}

fn decode_status(message: &[u8]) -> Result<(i32, &str), Refused> {
    let (mut code, mut description) = (0, "");
    for field in Fields(message) {
        match field? {
            (2, Field::Bytes(message)) => description = text(message)?,
            (3, Field::Varint(value)) => code = value as i32,
            (2 | 3, _) => return Err(Refused),
            _ => {}
        }
    }
    Ok((code, description))
}

fn decode_attribute(message: &[u8]) -> Result<(&str, Option<ValueRef<'_>>), Refused> {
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

fn decode_value(message: &[u8]) -> Result<Option<ValueRef<'_>>, Refused> {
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
