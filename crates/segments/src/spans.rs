//! A span that borrows from the request it came in, or from the one prost decoded.

use std::borrow::Cow;

use crate::attributes::{ValueRef, storable};
use crate::otel_proto::tonic::trace::v1::{
    Span,
    span::{Event, Link},
};
use crate::request::{by_prost, decode_attribute};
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
