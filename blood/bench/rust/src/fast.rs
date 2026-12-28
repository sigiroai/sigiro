//! Trace ingest redesigned: borrow from the request, write JSON straight into one reused buffer,
//! and encode each resource and scope once instead of once per span. `../../src/ingest.blood` is
//! the same design in Blood; keep the two alike, or the comparison means nothing.

use std::sync::Arc;

use arrow::array::{
    ArrayBuilder, ArrayRef, Int32Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use sha2::{Digest, Sha256};

use crate::wire::{Bad, Cursor, MAX_DEPTH, enter};

const LARGE_VALUE_BYTES: usize = 1024;
const DAY_US: i64 = 86_400_000_000;

/// Buffers kept between requests.
#[derive(Default)]
pub struct Scratch {
    json: Vec<u8>,
    sorted: Vec<u8>,
    events: Vec<u8>,
    links: Vec<u8>,
}

/// One member of a JSON object already written to `Scratch::json`.
struct Member<'a> {
    key: &'a str,
    from: usize,
    to: usize,
}

#[derive(Clone, Copy)]
enum Value<'a> {
    None,
    Str(&'a str),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(&'a [u8]),
    /// An `ArrayValue` message and the depth left inside it.
    Array(&'a [u8], u32),
    /// A `KeyValueList` message and the depth left inside it.
    Map(&'a [u8], u32),
}

impl Value<'_> {
    /// Whether sigiro stores the value: JSON has no NaN or infinity.
    fn stored(self) -> bool {
        match self {
            Value::None => false,
            Value::Double(d) => d.is_finite(),
            _ => true,
        }
    }
}

fn parse_value<'a>(data: &'a [u8], depth: u32) -> Result<Value<'a>, Bad> {
    let mut c = Cursor::new(data);
    let mut value = Value::None;
    while let Some(field) = c.field()? {
        value = match field {
            (1, 2) => Value::Str(c.str()?),
            (2, 0) => Value::Bool(c.varint()? != 0),
            (3, 0) => Value::Int(c.varint()? as i64),
            (4, 1) => Value::Double(f64::from_le_bytes(c.fixed()?)),
            // prost merges a repeated array or map; no exporter sends one, so refuse it.
            (5, 2) if !matches!(value, Value::Array(..)) => Value::Array(c.bytes()?, enter(depth)?),
            (6, 2) if !matches!(value, Value::Map(..)) => Value::Map(c.bytes()?, enter(depth)?),
            (7, 2) => Value::Bytes(c.bytes()?),
            (8, 0) => Value::Int(i64::from(c.varint()? as i32)),
            (1..=8, _) => return Err(Bad),
            (n, w) => {
                c.skip(n, w, depth)?;
                value
            }
        };
    }
    Ok(value)
}

fn parse_attribute<'a>(data: &'a [u8], depth: u32) -> Result<(&'a str, Value<'a>), Bad> {
    let mut c = Cursor::new(data);
    let (mut key, mut value, mut seen) = ("", Value::None, false);
    while let Some(field) = c.field()? {
        match field {
            (1, 2) => key = c.str()?,
            (2, 2) if !seen => {
                value = parse_value(c.bytes()?, enter(depth)?)?;
                seen = true;
            }
            (3, 0) => drop(c.varint()?),
            (1..=3, _) => return Err(Bad),
            (n, w) => c.skip(n, w, depth)?,
        }
    }
    Ok((key, value))
}

fn needs_escape(b: u8) -> bool {
    b < 0x20 || b == b'"' || b == b'\\'
}

fn push_escaped(out: &mut Vec<u8>, b: u8) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    match b {
        b'"' => out.extend_from_slice(b"\\\""),
        b'\\' => out.extend_from_slice(b"\\\\"),
        b'\n' => out.extend_from_slice(b"\\n"),
        b'\r' => out.extend_from_slice(b"\\r"),
        b'\t' => out.extend_from_slice(b"\\t"),
        8 => out.extend_from_slice(b"\\b"),
        12 => out.extend_from_slice(b"\\f"),
        _ => {
            out.extend_from_slice(b"\\u00");
            out.push(HEX[usize::from(b >> 4)]);
            out.push(HEX[usize::from(b & 15)]);
        }
    }
}

/// The offset of the first byte JSON must escape, or `text.len()`.
fn find_escape(text: &[u8]) -> usize {
    let mut at = 0;
    #[cfg(target_arch = "x86_64")]
    while let Some(block) = text[at..].first_chunk::<16>() {
        use std::arch::x86_64::*;
        // SAFETY: SSE2 is part of x86_64, and `block` is 16 readable bytes.
        let mask = unsafe {
            let v = _mm_loadu_si128(block.as_ptr().cast());
            let control = _mm_cmpeq_epi8(_mm_min_epu8(v, _mm_set1_epi8(0x1f)), v);
            let quote = _mm_cmpeq_epi8(v, _mm_set1_epi8(b'"' as i8));
            let slash = _mm_cmpeq_epi8(v, _mm_set1_epi8(b'\\' as i8));
            _mm_movemask_epi8(_mm_or_si128(control, _mm_or_si128(quote, slash)))
        };
        if mask != 0 {
            return at + mask.trailing_zeros() as usize;
        }
        at += 16;
    }
    while at < text.len() && !needs_escape(text[at]) {
        at += 1;
    }
    at
}

fn push_str(out: &mut Vec<u8>, text: &str) {
    let mut rest = text.as_bytes();
    out.reserve(rest.len() + 2);
    out.push(b'"');
    loop {
        let clean = find_escape(rest);
        out.extend_from_slice(&rest[..clean]);
        let Some(&b) = rest.get(clean) else { break };
        push_escaped(out, b);
        rest = &rest[clean + 1..];
    }
    out.push(b'"');
}

fn push_hex(out: &mut Vec<u8>, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.extend(
        bytes
            .iter()
            .flat_map(|b| [HEX[usize::from(b >> 4)], HEX[usize::from(b & 15)]]),
    );
}

fn push_int(out: &mut Vec<u8>, value: i64) {
    if value < 0 {
        out.push(b'-');
    }
    push_uint(out, value.unsigned_abs());
}

fn push_uint(out: &mut Vec<u8>, mut value: u64) {
    let mut digits = [0u8; 20];
    let mut at = 20;
    loop {
        at -= 1;
        digits[at] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(&digits[at..]);
}

/// Append `value`'s JSON to `json`. The value must be `stored`.
fn push_value(json: &mut Vec<u8>, sorted: &mut Vec<u8>, value: Value<'_>) -> Result<(), Bad> {
    match value {
        Value::None => {}
        Value::Str(s) => push_str(json, s),
        Value::Bool(b) => json.extend_from_slice(if b { b"true" } else { b"false" }),
        Value::Int(i) => push_int(json, i),
        Value::Double(d) => json.extend_from_slice(zmij::Buffer::new().format_finite(d).as_bytes()),
        Value::Bytes(b) => {
            json.push(b'"');
            push_hex(json, b);
            json.push(b'"');
        }
        Value::Array(data, depth) => {
            json.push(b'[');
            let start = json.len();
            let mut c = Cursor::new(data);
            while let Some(field) = c.field()? {
                match field {
                    (1, 2) => {
                        let item = parse_value(c.bytes()?, enter(depth)?)?;
                        if item.stored() {
                            if json.len() > start {
                                json.push(b',');
                            }
                            push_value(json, sorted, item)?;
                        }
                    }
                    (1, _) => return Err(Bad),
                    (n, w) => c.skip(n, w, depth)?,
                }
            }
            json.push(b']');
        }
        Value::Map(data, depth) => {
            let mut object = Object::open(json);
            let mut c = Cursor::new(data);
            while let Some(field) = c.field()? {
                match field {
                    (1, 2) => {
                        let (key, value) = parse_attribute(c.bytes()?, enter(depth)?)?;
                        object.push(json, sorted, key, value)?;
                    }
                    (1, _) => return Err(Bad),
                    (n, w) => c.skip(n, w, depth)?,
                }
            }
            object.close(json, sorted);
        }
    }
    Ok(())
}

/// A JSON object being written at the end of a buffer. Members go out in arrival order; `close`
/// reorders them only when the keys did not already arrive sorted and unique.
struct Object<'a> {
    start: usize,
    members: Vec<Member<'a>>,
    ordered: bool,
}

impl<'a> Object<'a> {
    fn open(json: &mut Vec<u8>) -> Self {
        let start = json.len();
        json.push(b'{');
        Self {
            start,
            members: Vec::new(),
            ordered: true,
        }
    }

    fn reopen(&mut self, json: &mut Vec<u8>) {
        self.start = json.len();
        json.push(b'{');
        self.members.clear();
        self.ordered = true;
    }

    /// Write one member and return where its value starts, or `None` if it is not stored.
    fn push(
        &mut self,
        json: &mut Vec<u8>,
        sorted: &mut Vec<u8>,
        key: &'a str,
        value: Value<'a>,
    ) -> Result<Option<usize>, Bad> {
        if !value.stored() {
            // Its contents still have to be valid; only messages can hide something, and those
            // are always stored.
            return Ok(None);
        }
        if let Some(last) = self.members.last() {
            json.push(b',');
            self.ordered &= last.key < key;
        }
        let from = json.len();
        push_str(json, key);
        json.push(b':');
        let value_at = json.len();
        push_value(json, sorted, value)?;
        self.members.push(Member {
            key,
            from,
            to: json.len(),
        });
        Ok(Some(value_at))
    }

    /// Take the member just written back out.
    fn pop(&mut self, json: &mut Vec<u8>, ordered_before: bool) {
        self.members.pop();
        self.ordered = ordered_before;
        json.truncate(self.members.last().map_or(self.start + 1, |m| m.to));
    }

    fn close(&mut self, json: &mut Vec<u8>, sorted: &mut Vec<u8>) {
        if !self.ordered {
            // Stable, so the last of several equal keys is the last to arrive, and wins.
            self.members.sort_by(|a, b| a.key.cmp(b.key));
            let base = sorted.len();
            for (i, m) in self.members.iter().enumerate() {
                if self
                    .members
                    .get(i + 1)
                    .is_some_and(|next| next.key == m.key)
                {
                    continue;
                }
                if sorted.len() > base {
                    sorted.push(b',');
                }
                sorted.extend_from_slice(&json[m.from..m.to]);
            }
            json.truncate(self.start + 1);
            json.extend_from_slice(&sorted[base..]);
            sorted.truncate(base);
        }
        json.push(b'}');
    }
}

/// What every span of one resource shares.
#[derive(Default)]
struct Resource<'a> {
    json: String,
    service_name: Option<&'a str>,
    service_namespace: Option<&'a str>,
    service_instance_id: Option<&'a str>,
}

#[derive(Default)]
struct Scope<'a> {
    json: String,
    /// `None` when the request names no scope.
    name_version: Option<(&'a str, &'a str)>,
}

fn text(json: &[u8]) -> &str {
    // SAFETY: the buffers only ever receive whole `&str`s and ASCII.
    unsafe { std::str::from_utf8_unchecked(json) }
}

#[derive(Default)]
struct Columns {
    timestamp: TimestampMicrosecondBuilder,
    end_timestamp: TimestampMicrosecondBuilder,
    duration: Int64Builder,
    trace_id: StringBuilder,
    span_id: StringBuilder,
    parent_span_id: StringBuilder,
    trace_state: StringBuilder,
    service_name: StringBuilder,
    service_namespace: StringBuilder,
    service_instance_id: StringBuilder,
    span_name: StringBuilder,
    span_kind: Int32Builder,
    status_code: Int32Builder,
    status_message: StringBuilder,
    resource_attributes: StringBuilder,
    scope_name: StringBuilder,
    scope_version: StringBuilder,
    scope_attributes: StringBuilder,
    span_attributes: StringBuilder,
    events_json: StringBuilder,
    links_json: StringBuilder,
    dropped_attributes_count: Int32Builder,
    dropped_events_count: Int32Builder,
    dropped_links_count: Int32Builder,
    flags: Int32Builder,
    span_attribute_refs: StringBuilder,
    value_timestamp: TimestampMicrosecondBuilder,
    value_hash: StringBuilder,
    value: StringBuilder,
}

pub struct Traces {
    pub spans: RecordBatch,
    pub values: RecordBatch,
    pub clamped_spans: usize,
}

/// The same result as `sigiro_segments::transform_traces_split` for protobuf input. `schemas` are
/// that function's span and value schemas.
pub fn transform(
    data: &[u8],
    scratch: &mut Scratch,
    schemas: &(SchemaRef, SchemaRef),
) -> Result<Traces, Bad> {
    let mut columns = Columns::default();
    let mut clamped_spans = 0;
    let mut c = Cursor::new(data);
    while let Some(field) = c.field()? {
        match field {
            (1, 2) => resource_spans(
                c.bytes()?,
                enter(MAX_DEPTH)?,
                scratch,
                &mut columns,
                &mut clamped_spans,
            )?,
            (1, _) => return Err(Bad),
            (n, w) => c.skip(n, w, MAX_DEPTH)?,
        }
    }
    let (spans, values) = columns.finish(schemas);
    Ok(Traces {
        spans,
        values,
        clamped_spans,
    })
}

fn resource_spans(
    data: &[u8],
    depth: u32,
    scratch: &mut Scratch,
    columns: &mut Columns,
    clamped: &mut usize,
) -> Result<(), Bad> {
    // The resource may follow its spans, so read it first.
    let mut resource = Resource::default();
    scratch.json.clear();
    let mut object = Object::open(&mut scratch.json);
    let mut c = Cursor::new(data);
    while let Some(field) = c.field()? {
        match field {
            (1, 2) => read_resource(
                c.bytes()?,
                enter(depth)?,
                scratch,
                &mut object,
                &mut resource,
            )?,
            (2, 2) => drop(c.bytes()?),
            (3, 2) => drop(c.str()?),
            (1..=3, _) => return Err(Bad),
            (n, w) => c.skip(n, w, depth)?,
        }
    }
    object.close(&mut scratch.json, &mut scratch.sorted);
    resource.json = text(&scratch.json).to_owned();

    let mut c = Cursor::new(data);
    while let Some((n, w)) = c.field()? {
        if n == 2 {
            scope_spans(
                c.bytes()?,
                enter(depth)?,
                scratch,
                &resource,
                columns,
                clamped,
            )?;
        } else {
            c.skip(n, w, depth)?;
        }
    }
    Ok(())
}

fn read_resource<'a>(
    data: &'a [u8],
    depth: u32,
    scratch: &mut Scratch,
    object: &mut Object<'a>,
    resource: &mut Resource<'a>,
) -> Result<(), Bad> {
    let mut c = Cursor::new(data);
    while let Some(field) = c.field()? {
        match field {
            (1, 2) => {
                let (key, value) = parse_attribute(c.bytes()?, enter(depth)?)?;
                if let Value::Str(s) = value
                    && !s.is_empty()
                {
                    let slot = match key {
                        "service.name" => Some(&mut resource.service_name),
                        "service.namespace" => Some(&mut resource.service_namespace),
                        "service.instance.id" => Some(&mut resource.service_instance_id),
                        _ => None,
                    };
                    if let Some(slot) = slot {
                        slot.get_or_insert(s);
                    }
                }
                object.push(&mut scratch.json, &mut scratch.sorted, key, value)?;
            }
            (2, 0) => drop(c.varint()?),
            (3, 2) => check_entity(c.bytes()?, enter(depth)?)?,
            (1..=3, _) => return Err(Bad),
            (n, w) => c.skip(n, w, depth)?,
        }
    }
    Ok(())
}

/// Entity references are not stored, but a malformed one still refuses the request.
fn check_entity(data: &[u8], depth: u32) -> Result<(), Bad> {
    let mut c = Cursor::new(data);
    while let Some(field) = c.field()? {
        match field {
            (1..=4, 2) => drop(c.str()?),
            (1..=4, _) => return Err(Bad),
            (n, w) => c.skip(n, w, depth)?,
        }
    }
    Ok(())
}

fn scope_spans(
    data: &[u8],
    depth: u32,
    scratch: &mut Scratch,
    resource: &Resource<'_>,
    columns: &mut Columns,
    clamped: &mut usize,
) -> Result<(), Bad> {
    let mut scope = Scope::default();
    scratch.json.clear();
    let mut object = Object::open(&mut scratch.json);
    let mut c = Cursor::new(data);
    while let Some(field) = c.field()? {
        match field {
            (1, 2) => read_scope(c.bytes()?, enter(depth)?, scratch, &mut object, &mut scope)?,
            (2, 2) => drop(c.bytes()?),
            (3, 2) => drop(c.str()?),
            (1..=3, _) => return Err(Bad),
            (n, w) => c.skip(n, w, depth)?,
        }
    }
    object.close(&mut scratch.json, &mut scratch.sorted);
    scope.json = text(&scratch.json).to_owned();

    let mut attributes = Object {
        start: 0,
        members: Vec::new(),
        ordered: true,
    };
    let mut refs: Vec<(&str, usize)> = Vec::new();
    let mut c = Cursor::new(data);
    while let Some((n, w)) = c.field()? {
        if n == 2 {
            let span = c.bytes()?;
            read_span(
                span,
                enter(depth)?,
                scratch,
                (resource, &scope),
                columns,
                clamped,
                (&mut attributes, &mut refs),
            )?;
        } else {
            c.skip(n, w, depth)?;
        }
    }
    Ok(())
}

fn read_scope<'a>(
    data: &'a [u8],
    depth: u32,
    scratch: &mut Scratch,
    object: &mut Object<'a>,
    scope: &mut Scope<'a>,
) -> Result<(), Bad> {
    let (name, version) = scope.name_version.get_or_insert(("", ""));
    let mut c = Cursor::new(data);
    while let Some(field) = c.field()? {
        match field {
            (1, 2) => *name = c.str()?,
            (2, 2) => *version = c.str()?,
            (3, 2) => {
                let (key, value) = parse_attribute(c.bytes()?, enter(depth)?)?;
                object.push(&mut scratch.json, &mut scratch.sorted, key, value)?;
            }
            (4, 0) => drop(c.varint()?),
            (1..=4, _) => return Err(Bad),
            (n, w) => c.skip(n, w, depth)?,
        }
    }
    Ok(())
}

fn micros(nanos: u64) -> Result<i64, Bad> {
    i64::try_from(nanos).map(|n| n / 1000).map_err(|_| Bad)
}

/// Append an ID of exactly `N` bytes, not all zero, as hex.
fn append_id<const N: usize>(column: &mut StringBuilder, id: &[u8]) -> Result<(), Bad> {
    if id.len() != N || id.iter().all(|&b| b == 0) {
        return Err(Bad);
    }
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut hex = [0u8; 32];
    for (pair, b) in hex.chunks_exact_mut(2).zip(id) {
        pair[0] = HEX[usize::from(b >> 4)];
        pair[1] = HEX[usize::from(b & 15)];
    }
    column.append_value(text(&hex[..2 * N]));
    Ok(())
}

fn read_span<'a>(
    data: &'a [u8],
    depth: u32,
    scratch: &mut Scratch,
    (resource, scope): (&Resource<'_>, &Scope<'_>),
    columns: &mut Columns,
    clamped: &mut usize,
    (attributes, refs): (&mut Object<'a>, &mut Vec<(&'a str, usize)>),
) -> Result<(), Bad> {
    scratch.json.clear();
    scratch.events.clear();
    scratch.links.clear();
    refs.clear();
    attributes.reopen(&mut scratch.json);
    let (mut trace_id, mut span_id, mut parent): (&[u8], &[u8], &[u8]) = (&[], &[], &[]);
    let (mut state, mut name, mut message) = ("", "", "");
    let (mut kind, mut code, mut flags) = (0i32, 0i32, 0u32);
    let (mut start, mut end) = (0u64, 0u64);
    let mut dropped = [0i32; 3];
    let first_value = columns.value.len();
    let mut c = Cursor::new(data);
    while let Some(field) = c.field()? {
        match field {
            (1, 2) => trace_id = c.bytes()?,
            (2, 2) => span_id = c.bytes()?,
            (3, 2) => state = c.str()?,
            (4, 2) => parent = c.bytes()?,
            (5, 2) => name = c.str()?,
            (6, 0) => kind = c.varint()? as i32,
            (7, 1) => start = u64::from_le_bytes(c.fixed()?),
            (8, 1) => end = u64::from_le_bytes(c.fixed()?),
            (9, 2) => {
                let (key, value) = parse_attribute(c.bytes()?, enter(depth)?)?;
                let ordered = attributes.ordered;
                let at = attributes.push(&mut scratch.json, &mut scratch.sorted, key, value)?;
                if let Some(at) = at
                    && scratch.json.len() - at >= LARGE_VALUE_BYTES
                {
                    refs.push((key, columns.value.len()));
                    columns.value.append_value(text(&scratch.json[at..]));
                    attributes.pop(&mut scratch.json, ordered);
                }
            }
            (10, 0) => dropped[0] = c.varint()? as i32,
            (11, 2) => {
                let event = c.bytes()?;
                read_event(
                    event,
                    enter(depth)?,
                    &mut scratch.events,
                    &mut scratch.sorted,
                )?;
            }
            (12, 0) => dropped[1] = c.varint()? as i32,
            (13, 2) => {
                let link = c.bytes()?;
                read_link(link, enter(depth)?, &mut scratch.links, &mut scratch.sorted)?;
            }
            (14, 0) => dropped[2] = c.varint()? as i32,
            (15, 2) => {
                let depth = enter(depth)?;
                let mut c = Cursor::new(c.bytes()?);
                while let Some(field) = c.field()? {
                    match field {
                        (2, 2) => message = c.str()?,
                        (3, 0) => code = c.varint()? as i32,
                        (2..=3, _) => return Err(Bad),
                        (n, w) => c.skip(n, w, depth)?,
                    }
                }
            }
            (16, 5) => flags = u32::from_le_bytes(c.fixed()?),
            (1..=16, _) => return Err(Bad),
            (n, w) => c.skip(n, w, depth)?,
        }
    }
    attributes.close(&mut scratch.json, &mut scratch.sorted);

    let (_, _) = (micros(start)?, micros(end)?);
    if end < start {
        *clamped += 1;
        end = start;
    }
    if name.is_empty() {
        return Err(Bad);
    }
    let timestamp = micros(start)?;
    columns.timestamp.append_value(timestamp);
    columns.end_timestamp.append_value(micros(end)?);
    columns.duration.append_value(micros(end - start)?);
    append_id::<16>(&mut columns.trace_id, trace_id)?;
    append_id::<8>(&mut columns.span_id, span_id)?;
    if parent.is_empty() {
        columns.parent_span_id.append_null();
    } else {
        append_id::<8>(&mut columns.parent_span_id, parent)?;
    }
    let some = |s: &'a str| (!s.is_empty()).then_some(s);
    columns.trace_state.append_option(some(state));
    columns
        .service_name
        .append_value(resource.service_name.unwrap_or("unknown_service"));
    columns
        .service_namespace
        .append_option(resource.service_namespace);
    columns
        .service_instance_id
        .append_option(resource.service_instance_id);
    columns.span_name.append_value(name);
    columns.span_kind.append_value(kind);
    columns.status_code.append_value(code);
    columns.status_message.append_option(some(message));
    columns.resource_attributes.append_value(&resource.json);
    columns
        .scope_name
        .append_option(scope.name_version.map(|s| s.0));
    columns
        .scope_version
        .append_option(scope.name_version.map(|s| s.1));
    columns.scope_attributes.append_value(&scope.json);
    columns.span_attributes.append_value(text(&scratch.json));
    for (out, json) in [
        (&mut columns.events_json, &mut scratch.events),
        (&mut columns.links_json, &mut scratch.links),
    ] {
        json.extend_from_slice(if json.is_empty() { b"[]" } else { b"]" });
        out.append_value(text(json));
    }
    columns.dropped_attributes_count.append_value(dropped[0]);
    columns.dropped_events_count.append_value(dropped[1]);
    columns.dropped_links_count.append_value(dropped[2]);
    columns.flags.append_value(flags as i32);
    columns.append_refs(refs, first_value, timestamp, scratch);
    Ok(())
}

fn read_event(
    data: &[u8],
    depth: u32,
    json: &mut Vec<u8>,
    sorted: &mut Vec<u8>,
) -> Result<(), Bad> {
    json.push(if json.is_empty() { b'[' } else { b',' });
    json.extend_from_slice(b"{\"attributes\":");
    let mut object = Object::open(json);
    let (mut time, mut name) = (0u64, "");
    let mut c = Cursor::new(data);
    while let Some(field) = c.field()? {
        match field {
            (1, 1) => time = u64::from_le_bytes(c.fixed()?),
            (2, 2) => name = c.str()?,
            (3, 2) => {
                let (key, value) = parse_attribute(c.bytes()?, enter(depth)?)?;
                object.push(json, sorted, key, value)?;
            }
            (4, 0) => drop(c.varint()?),
            (1..=4, _) => return Err(Bad),
            (n, w) => c.skip(n, w, depth)?,
        }
    }
    object.close(json, sorted);
    json.extend_from_slice(b",\"name\":");
    push_str(json, name);
    json.extend_from_slice(b",\"time_unix_nano\":");
    push_uint(json, time);
    json.push(b'}');
    Ok(())
}

fn read_link(data: &[u8], depth: u32, json: &mut Vec<u8>, sorted: &mut Vec<u8>) -> Result<(), Bad> {
    json.push(if json.is_empty() { b'[' } else { b',' });
    json.extend_from_slice(b"{\"attributes\":");
    let mut object = Object::open(json);
    let (mut trace_id, mut span_id, mut state): (&[u8], &[u8], &str) = (&[], &[], "");
    let mut c = Cursor::new(data);
    while let Some(field) = c.field()? {
        match field {
            (1, 2) => trace_id = c.bytes()?,
            (2, 2) => span_id = c.bytes()?,
            (3, 2) => state = c.str()?,
            (4, 2) => {
                let (key, value) = parse_attribute(c.bytes()?, enter(depth)?)?;
                object.push(json, sorted, key, value)?;
            }
            (5, 0) => drop(c.varint()?),
            (6, 5) => drop(c.fixed::<4>()?),
            (1..=6, _) => return Err(Bad),
            (n, w) => c.skip(n, w, depth)?,
        }
    }
    object.close(json, sorted);
    json.extend_from_slice(b",\"span_id\":\"");
    push_hex(json, span_id);
    json.extend_from_slice(b"\",\"trace_id\":\"");
    push_hex(json, trace_id);
    json.extend_from_slice(b"\",\"trace_state\":");
    push_str(json, state);
    json.push(b'}');
    Ok(())
}

impl Columns {
    /// Hash the large values this span just added and point the span at them.
    fn append_refs(
        &mut self,
        refs: &mut [(&str, usize)],
        first: usize,
        timestamp: i64,
        scratch: &mut Scratch,
    ) {
        if refs.is_empty() {
            self.span_attribute_refs.append_null();
            return;
        }
        let day_end = timestamp.saturating_add(DAY_US - 1 - timestamp.rem_euclid(DAY_US));
        let bounds = self.value.offsets_slice();
        let bytes = self.value.values_slice();
        let mut hashes = Vec::with_capacity(refs.len());
        for row in first..first + refs.len() {
            let value = &bytes[bounds[row] as usize..bounds[row + 1] as usize];
            let mut hex = Vec::with_capacity(32);
            push_hex(&mut hex, &Sha256::digest(value)[..16]);
            hashes.push(hex);
        }
        for hash in &hashes {
            self.value_timestamp.append_value(day_end);
            self.value_hash.append_value(text(hash));
        }
        refs.sort_by(|a, b| a.0.cmp(b.0));
        let json = &mut scratch.json;
        json.clear();
        json.push(b'{');
        for (i, (key, row)) in refs.iter().enumerate() {
            if refs.get(i + 1).is_some_and(|next| next.0 == *key) {
                continue;
            }
            if json.len() > 1 {
                json.push(b',');
            }
            push_str(json, key);
            json.extend_from_slice(b":\"");
            json.extend_from_slice(&hashes[row - first]);
            json.push(b'"');
        }
        json.push(b'}');
        self.span_attribute_refs.append_value(text(json));
    }

    fn finish(mut self, (spans, values): &(SchemaRef, SchemaRef)) -> (RecordBatch, RecordBatch) {
        let zone = |mut b: TimestampMicrosecondBuilder| -> ArrayRef {
            Arc::new(b.finish().with_timezone("UTC"))
        };
        let arrays: Vec<ArrayRef> = vec![
            zone(self.timestamp),
            zone(self.end_timestamp),
            Arc::new(self.duration.finish()),
            Arc::new(self.trace_id.finish()),
            Arc::new(self.span_id.finish()),
            Arc::new(self.parent_span_id.finish()),
            Arc::new(self.trace_state.finish()),
            Arc::new(self.service_name.finish()),
            Arc::new(self.service_namespace.finish()),
            Arc::new(self.service_instance_id.finish()),
            Arc::new(self.span_name.finish()),
            Arc::new(self.span_kind.finish()),
            Arc::new(self.status_code.finish()),
            Arc::new(self.status_message.finish()),
            Arc::new(self.resource_attributes.finish()),
            Arc::new(self.scope_name.finish()),
            Arc::new(self.scope_version.finish()),
            Arc::new(self.scope_attributes.finish()),
            Arc::new(self.span_attributes.finish()),
            Arc::new(self.events_json.finish()),
            Arc::new(self.links_json.finish()),
            Arc::new(self.dropped_attributes_count.finish()),
            Arc::new(self.dropped_events_count.finish()),
            Arc::new(self.dropped_links_count.finish()),
            Arc::new(self.flags.finish()),
            Arc::new(self.span_attribute_refs.finish()),
        ];
        let value_arrays: Vec<ArrayRef> = vec![
            zone(self.value_timestamp),
            Arc::new(self.value_hash.finish()),
            Arc::new(self.value.finish()),
        ];
        (
            RecordBatch::try_new(spans.clone(), arrays).expect("columns match sigiro's schema"),
            RecordBatch::try_new(values.clone(), value_arrays).expect("columns match the schema"),
        )
    }
}
