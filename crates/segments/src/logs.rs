//! A log record that borrows from the request it came in, or from the one prost decoded.

use std::borrow::Cow;

use crate::attributes::{ValueRef, storable};
use crate::otel_proto::tonic::common::v1::{AnyValue, any_value::Value};
use crate::otel_proto::tonic::logs::v1::LogRecord;
use crate::request::{by_prost, decode_attribute, decode_value};
use crate::wire::{Field, Fields, Refused, text};

#[derive(Default)]
pub(crate) struct LogRef<'a> {
    pub(crate) time_unix_nano: u64,
    pub(crate) observed_time_unix_nano: u64,
    pub(crate) severity_number: i32,
    pub(crate) severity_text: &'a str,
    /// The text of a string body, the JSON of any other, or nothing.
    pub(crate) body: Cow<'a, str>,
    /// In the order sent, without the ones JSON cannot hold.
    pub(crate) attributes: Vec<(&'a str, ValueRef<'a>)>,
    pub(crate) trace_id: &'a [u8],
    pub(crate) span_id: &'a [u8],
    pub(crate) event_name: &'a str,
}

impl<'a> From<&'a LogRecord> for LogRef<'a> {
    fn from(log: &'a LogRecord) -> Self {
        Self {
            time_unix_nano: log.time_unix_nano,
            observed_time_unix_nano: log.observed_time_unix_nano,
            severity_number: log.severity_number,
            severity_text: &log.severity_text,
            body: log.body.as_ref().map(body_text).unwrap_or_default(),
            attributes: storable(&log.attributes).collect(),
            trace_id: &log.trace_id,
            span_id: &log.span_id,
            event_name: &log.event_name,
        }
    }
}

fn body_text(body: &AnyValue) -> Cow<'_, str> {
    match &body.value {
        Some(Value::StringValue(text)) => Cow::Borrowed(text),
        Some(_) => Cow::Owned(serde_json::to_string(&ValueRef::new(body)).unwrap_or_default()),
        None => Cow::Borrowed(""),
    }
}

/// A number of a narrower type is the low bits of its varint, as in prost.
pub(crate) fn decode_log(message: &[u8]) -> Result<LogRef<'_>, Refused> {
    let mut log = LogRef {
        attributes: Vec::with_capacity(8),
        ..Default::default()
    };
    let mut has_body = false;
    for field in Fields(message) {
        match field? {
            (1, Field::Fixed64(time)) => log.time_unix_nano = time,
            (2, Field::Varint(number)) => log.severity_number = number as i32,
            (3, Field::Bytes(severity)) => log.severity_text = text(severity)?,
            (5, Field::Bytes(body)) if !has_body => {
                has_body = true;
                log.body = match decode_value(body)? {
                    Some(ValueRef::Str(text)) => Cow::Borrowed(text),
                    _ => Cow::Owned(body_text(&by_prost(body)?).into_owned()),
                };
            }
            (6, Field::Bytes(attribute)) => {
                let (key, value) = decode_attribute(attribute)?;
                log.attributes.extend(value.map(|value| (key, value)));
            }
            (7, Field::Varint(_)) | (8, Field::Fixed32(_)) => {}
            (9, Field::Bytes(id)) => log.trace_id = id,
            (10, Field::Bytes(id)) => log.span_id = id,
            (11, Field::Fixed64(time)) => log.observed_time_unix_nano = time,
            (12, Field::Bytes(name)) => log.event_name = text(name)?,
            (1..=3 | 5..=12, _) => return Err(Refused),
            _ => {}
        }
    }
    Ok(log)
}
