use std::sync::Arc;

use arrow::array::{
    ArrayBuilder, ArrayRef, Int64Array, ListArray, StringBuilder, StringViewBuilder,
    TimestampMicrosecondArray, UInt32Builder,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use sigiro_otlp::buffa::{LazyMessageView, LazyRepeatedView, RepeatedView};
use sigiro_otlp::collector::profiles::v1development::ExportProfilesServiceRequestLazyView;
use sigiro_otlp::profiles::v1development::{
    FunctionLazyView, KeyValueAndUnitLazyView, LineLazyView, LinkLazyView,
    ProfilesDictionaryLazyView, StackLazyView,
};

use crate::attributes::{Attributes, Value, decode_attributes};
use crate::{DecodeError, SpanId, TraceId, repeat};

/// Frames kept per stack (leaf side). Deeper stacks lose their outermost
/// callers.
const MAX_FRAMES: usize = 512;

/// The Profile attribute that names the Go runtime profile (cpu, heap,
/// goroutine, mutex, block). pprof has no such field and mutex and block
/// share sample types, so this is how an OTLP producer tells them apart.
const PROFILE_NAME_ATTR: &str = "go.pprof.name";

pub fn transform_otlp_profiles(bytes: &[u8]) -> Result<RecordBatch, DecodeError> {
    transform_profiles_request(crate::otlp::decode(bytes)?)
}

/// The tables samples point into, decoded once because every sample looks things up in them.
struct Dictionary<'a> {
    string_table: RepeatedView<'a, &'a str>,
    stack_table: Vec<StackLazyView<'a>>,
    location_table: Vec<Location<'a>>,
    function_table: Vec<FunctionLazyView<'a>>,
    link_table: Vec<LinkLazyView<'a>>,
    attribute_table: Vec<KeyValueAndUnitLazyView<'a>>,
}

struct Location<'a> {
    address: u64,
    lines: Vec<LineLazyView<'a>>,
}

fn table<'a, V: LazyMessageView<'a>>(
    messages: &LazyRepeatedView<'a, V>,
) -> Result<Vec<V>, DecodeError> {
    Ok(messages.iter().collect::<Result<_, _>>()?)
}

impl<'a> Dictionary<'a> {
    fn decode(dict: ProfilesDictionaryLazyView<'a>) -> Result<Self, DecodeError> {
        let mut location_table = Vec::with_capacity(dict.location_table.len());
        for location in &dict.location_table {
            let location = location?;
            location_table.push(Location {
                address: location.address,
                lines: table(&location.lines)?,
            });
        }
        Ok(Self {
            stack_table: table(&dict.stack_table)?,
            location_table,
            function_table: table(&dict.function_table)?,
            link_table: table(&dict.link_table)?,
            attribute_table: table(&dict.attribute_table)?,
            string_table: dict.string_table,
        })
    }
}

/// Resolve pprofile dictionary encoding into flat profile rows as a RecordBatch.
/// Resolution chain:
///   Sample.stack_index → Dictionary.stack_table[].location_indices[]
///   → Dictionary.location_table[].lines[].function_index
///   → Dictionary.function_table[].name_strindex
///   → Dictionary.string_table[]
pub(crate) fn profile_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("profile_id", DataType::Utf8View, true),
        Field::new("trace_id", DataType::Utf8, true),
        Field::new("span_id", DataType::Utf8, true),
        Field::new("service_name", DataType::Utf8View, false),
        crate::timestamp_field("timestamp"),
        Field::new("profile_type", DataType::Utf8View, true),
        Field::new("stack_trace", DataType::List(Arc::new(frame_field())), true),
        Field::new("value", DataType::Int64, true),
        Field::new("unit", DataType::Utf8View, true),
        Field::new("resource_attributes", DataType::Utf8View, true),
        Field::new("labels", DataType::Utf8, true),
    ]))
}

fn frame_field() -> Field {
    Field::new("item", DataType::Utf8View, true)
}

/// The display name of a sample type. Mutex and block profiles share the
/// pprof sample types `contentions` and `delay`, so with a known profile kind
/// they are stored as `mutex_count`, `mutex_duration`, `block_count` and
/// `block_duration`. The goroutine profile's `goroutine` type is stored as `goroutines`.
/// Everything else keeps its pprof name.
pub(crate) fn display_profile_type(kind: Option<&str>, sample_type: &str) -> String {
    match (kind, sample_type) {
        (Some(kind @ ("mutex" | "block")), "contentions") => format!("{kind}_count"),
        (Some(kind @ ("mutex" | "block")), "delay") => format!("{kind}_duration"),
        (_, "goroutine") => "goroutines".to_string(),
        _ => sample_type.to_string(),
    }
}

/// The columns every sample of a profile shares, stored once per profile.
#[derive(Default)]
struct Profiles {
    id: StringViewBuilder,
    service_name: StringViewBuilder,
    profile_type: StringViewBuilder,
    unit: StringViewBuilder,
    resource_attributes: StringViewBuilder,
}

struct Profile<'a> {
    id: &'a str,
    service_name: &'a str,
    profile_type: &'a str,
    unit: &'a str,
    resource_attributes: Option<&'a str>,
}

/// Which row of [`Profiles`] a sample came from.
type ProfileIndex = u32;

/// The names of stack frames, each stored once however many stacks it is in.
struct Frames {
    text: StringViewBuilder,
    /// Where the name at each index of the string table is in `text`, once a stack has used it.
    named: Vec<Option<FrameIndex>>,
    /// The same for locations known only by address.
    unnamed: Vec<Option<FrameIndex>>,
}

/// Which row of [`Frames::text`] a frame is.
type FrameIndex = u32;

impl Frames {
    fn new(dict: &Dictionary<'_>) -> Self {
        Self {
            text: StringViewBuilder::new(),
            named: vec![None; dict.string_table.len()],
            unnamed: vec![None; dict.location_table.len()],
        }
    }

    fn named(&mut self, string: usize, name: &str) -> FrameIndex {
        *self.named[string].get_or_insert_with(|| push_text(&mut self.text, name))
    }

    fn unnamed(&mut self, location: usize, address: u64) -> FrameIndex {
        *self.unnamed[location]
            .get_or_insert_with(|| push_text(&mut self.text, &format!("0x{address:x}")))
    }
}

fn push_text(text: &mut StringViewBuilder, value: &str) -> FrameIndex {
    text.append_value(value);
    text.len() as FrameIndex - 1
}

/// Column builders for profile rows.
#[derive(Default)]
struct Rows {
    profiles: Profiles,
    profile: UInt32Builder,
    trace_ids: StringBuilder,
    span_ids: StringBuilder,
    timestamps: Vec<i64>,
    stack_lengths: Vec<usize>,
    frames: UInt32Builder,
    values: Vec<i64>,
    labels: StringBuilder,
}

struct Row<'a> {
    profile: ProfileIndex,
    timestamp_us: i64,
    link: Option<&'a (TraceId, SpanId)>,
    stack: &'a [FrameIndex],
    value: i64,
    labels: Option<&'a str>,
}

impl Rows {
    fn add_profile(&mut self, profile: &Profile<'_>) -> ProfileIndex {
        let profiles = &mut self.profiles;
        profiles.id.append_value(profile.id);
        profiles.service_name.append_value(profile.service_name);
        profiles.profile_type.append_value(profile.profile_type);
        profiles.unit.append_value(profile.unit);
        profiles
            .resource_attributes
            .append_option(profile.resource_attributes);
        profiles.id.len() as ProfileIndex - 1
    }

    fn push(&mut self, row: &Row<'_>) {
        self.profile.append_value(row.profile);
        self.trace_ids
            .append_option(row.link.map(|(trace_id, _)| trace_id.as_ref()));
        self.span_ids
            .append_option(row.link.map(|(_, span_id)| span_id.as_ref()));
        self.timestamps.push(row.timestamp_us);
        self.stack_lengths.push(row.stack.len());
        self.frames.append_slice(row.stack);
        self.values.push(row.value);
        self.labels.append_option(row.labels);
    }

    fn finish(mut self, frames: &StringViewBuilder) -> Result<RecordBatch, DecodeError> {
        let profile = self.profile.finish();
        let stacks = ListArray::try_new(
            Arc::new(frame_field()),
            OffsetBuffer::from_lengths(self.stack_lengths),
            repeat(frames, &self.frames.finish())?,
            None,
        )?;
        let columns: Vec<ArrayRef> = vec![
            repeat(&self.profiles.id, &profile)?,
            Arc::new(self.trace_ids.finish()),
            Arc::new(self.span_ids.finish()),
            repeat(&self.profiles.service_name, &profile)?,
            Arc::new(
                TimestampMicrosecondArray::from(self.timestamps).with_timezone(crate::TIME_ZONE),
            ),
            repeat(&self.profiles.profile_type, &profile)?,
            Arc::new(stacks),
            Arc::new(Int64Array::from(self.values)),
            repeat(&self.profiles.unit, &profile)?,
            repeat(&self.profiles.resource_attributes, &profile)?,
            Arc::new(self.labels.finish()),
        ];
        Ok(RecordBatch::try_new(profile_schema(), columns)?)
    }
}

fn transform_profiles_request(
    request: ExportProfilesServiceRequestLazyView<'_>,
) -> Result<RecordBatch, DecodeError> {
    let mut rows = Rows::default();
    let Some(dict) = request.dictionary.get()? else {
        tracing::debug!("profiles request has no dictionary, returning empty batch");
        return rows.finish(&StringViewBuilder::new());
    };
    let dict = Dictionary::decode(dict)?;
    let string_table = &dict.string_table[..];
    let mut frames = Frames::new(&dict);

    let resolve_str = |idx: i32| -> Result<&str, DecodeError> {
        usize::try_from(idx)
            .ok()
            .and_then(|i| string_table.get(i).copied())
            .ok_or_else(|| {
                DecodeError::Parse(format!(
                    "string_table index {idx} out of bounds (table has {} entries)",
                    string_table.len()
                ))
            })
    };

    /// Resolve a stack from sample.stack_index through the dictionary tables.
    /// Returns its frames from root to leaf, expanding inlined frames,
    /// capped at MAX_FRAMES frames. Returns Err on any index out of bounds —
    /// malformed profiles are rejected entirely.
    fn resolve_stack(
        stack_index: i32,
        dict: &Dictionary<'_>,
        frames: &mut Frames,
    ) -> Result<Vec<FrameIndex>, DecodeError> {
        let stack = usize::try_from(stack_index)
            .ok()
            .and_then(|i| dict.stack_table.get(i))
            .ok_or_else(|| {
                DecodeError::Parse(format!(
                    "stack_table index {stack_index} out of bounds (table has {} entries)",
                    dict.stack_table.len()
                ))
            })?;
        let mut resolved = Vec::with_capacity(stack.location_indices.len().min(MAX_FRAMES));
        'locations: for (frame_pos, &loc_idx) in stack.location_indices.iter().enumerate() {
            let (location, loc) = usize::try_from(loc_idx)
                .ok()
                .and_then(|i| Some((i, dict.location_table.get(i)?)))
                .ok_or_else(|| {
                    DecodeError::Parse(format!(
                        "location_table index {loc_idx} out of bounds at stack {stack_index} frame {frame_pos} (table has {} entries)",
                        dict.location_table.len()
                    ))
                })?;
            if loc.lines.is_empty() {
                if loc.address == 0 {
                    return Err(DecodeError::Parse(format!(
                        "location index {loc_idx} has neither lines nor an address at stack {stack_index} frame {frame_pos}"
                    )));
                }
                resolved.push(frames.unnamed(location, loc.address));
            }

            for line in &loc.lines {
                if resolved.len() == MAX_FRAMES {
                    break 'locations;
                }
                let func = usize::try_from(line.function_index)
                    .ok()
                    .and_then(|i| dict.function_table.get(i))
                    .ok_or_else(|| {
                        DecodeError::Parse(format!(
                            "function_table index {} out of bounds at stack {stack_index} frame {frame_pos} (table has {} entries)",
                            line.function_index, dict.function_table.len()
                        ))
                    })?;
                let (string, name) = usize::try_from(func.name_strindex)
                    .ok()
                    .and_then(|i| Some((i, *dict.string_table.get(i)?)))
                    .ok_or_else(|| {
                        DecodeError::Parse(format!(
                            "string_table index {} out of bounds for function name at stack {stack_index} frame {frame_pos} (table has {} entries)",
                            func.name_strindex, dict.string_table.len()
                        ))
                    })?;
                resolved.push(frames.named(string, name));
            }
            if resolved.len() >= MAX_FRAMES {
                break;
            }
        }
        resolved.reverse();
        Ok(resolved)
    }

    fn resolve_link(
        link_index: i32,
        dict: &Dictionary<'_>,
    ) -> Result<Option<(TraceId, SpanId)>, DecodeError> {
        if link_index == 0 {
            return Ok(None);
        }

        let link_index = usize::try_from(link_index).map_err(|_| {
            DecodeError::Parse(format!(
                "link_table index {link_index} must not be negative"
            ))
        })?;
        let link = dict.link_table.get(link_index).ok_or_else(|| {
            DecodeError::Parse(format!(
                "link_table index {link_index} out of bounds (table has {} entries)",
                dict.link_table.len()
            ))
        })?;
        let trace_id = TraceId::try_new(const_hex::encode(link.trace_id)).map_err(|error| {
            DecodeError::Parse(format!(
                "invalid profile link trace_id at index {link_index}: {error}"
            ))
        })?;
        let span_id = SpanId::try_new(const_hex::encode(link.span_id)).map_err(|error| {
            DecodeError::Parse(format!(
                "invalid profile link span_id at index {link_index}: {error}"
            ))
        })?;

        Ok(Some((trace_id, span_id)))
    }

    let resolve_attrs = |indices: &[i32]| -> Result<Attributes<'_>, DecodeError> {
        let mut attributes = Vec::with_capacity(indices.len());
        for &idx in indices {
            let attr = usize::try_from(idx)
                .ok()
                .and_then(|i| dict.attribute_table.get(i))
                .ok_or_else(|| {
                    DecodeError::Parse(format!(
                        "attribute_table index {idx} out of bounds (table has {} entries)",
                        dict.attribute_table.len()
                    ))
                })?;
            let key = resolve_str(attr.key_strindex)?;
            if let Some(value) = attr.value.get()?
                && let Some(value) = Value::decode(&value)?
            {
                attributes.push((key, value));
            }
        }
        Ok(Attributes::new(attributes))
    };

    for rp in &request.resource_profiles {
        let rp = rp?;
        let resource = rp.resource.get()?;
        let attributes = match &resource {
            Some(resource) => decode_attributes(&resource.attributes)?,
            None => Vec::new(),
        };
        let service_name = attributes
            .iter()
            .find_map(|(key, value)| match value {
                Value::Str(name) if *key == "service.name" => Some(*name),
                _ => None,
            })
            .filter(|name| !name.is_empty())
            .unwrap_or(crate::otlp::UNKNOWN_SERVICE);
        let res_attrs_json = resource
            .filter(|resource| !resource.attributes.is_empty())
            .map(|_| Attributes::new(attributes).to_json());

        for sp in &rp.scope_profiles {
            for profile in &sp?.profiles {
                let profile = profile?;
                let ts_us = (profile.time_unix_nano / 1000) as i64;
                let pid_hex;
                let pid = if profile.profile_id.is_empty() {
                    ""
                } else {
                    pid_hex = const_hex::encode(profile.profile_id);
                    pid_hex.as_str()
                };

                let profile_attrs = resolve_attrs(&profile.attribute_indices)?;
                let kind = match profile_attrs.get(PROFILE_NAME_ATTR) {
                    Some(Value::Str(kind)) => Some(*kind),
                    _ => None,
                };

                let (ptype, punit) = match profile.sample_type.get()? {
                    Some(st) => (
                        display_profile_type(kind, resolve_str(st.type_strindex)?),
                        resolve_str(st.unit_strindex)?,
                    ),
                    None => (String::new(), ""),
                };

                let row_profile = rows.add_profile(&Profile {
                    id: pid,
                    service_name,
                    profile_type: &ptype,
                    unit: punit,
                    resource_attributes: res_attrs_json.as_deref(),
                });

                for sample in &profile.samples {
                    let sample = sample?;
                    let stack = resolve_stack(sample.stack_index, &dict, &mut frames)?;
                    let link = resolve_link(sample.link_index, &dict)?;
                    let labels = resolve_attrs(&sample.attribute_indices)?;
                    let labels = (!labels.is_empty()).then(|| labels.to_json());

                    let timestamp_count =
                        i64::try_from(sample.timestamps_unix_nano.len()).unwrap_or(i64::MAX);
                    let sample_values = std::iter::once(timestamp_count)
                        .take(usize::from(sample.values.is_empty()))
                        .chain(sample.values.iter().copied());

                    for val in sample_values {
                        rows.push(&Row {
                            profile: row_profile,
                            timestamp_us: ts_us,
                            link: link.as_ref(),
                            stack: &stack,
                            value: val,
                            labels: labels.as_deref(),
                        });
                    }
                }
            }
        }
    }

    rows.finish(&frames.text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mutex_and_block_types_are_disambiguated() {
        assert_eq!(
            display_profile_type(Some("mutex"), "contentions"),
            "mutex_count"
        );
        assert_eq!(
            display_profile_type(Some("block"), "delay"),
            "block_duration"
        );
        assert_eq!(display_profile_type(None, "contentions"), "contentions");
        assert_eq!(
            display_profile_type(Some("goroutine"), "goroutine"),
            "goroutines"
        );
        assert_eq!(display_profile_type(Some("cpu"), "cpu"), "cpu");
    }
}
