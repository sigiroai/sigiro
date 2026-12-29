use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{
    Array, Float64Builder, Int32Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use sigiro_otlp::buffa::{DecodeOptions, LazyMessageView, LazyRepeatedView};
use sigiro_otlp::collector::{
    logs::v1::ExportLogsServiceRequestLazyView, metrics::v1::ExportMetricsServiceRequestLazyView,
    trace::v1::ExportTraceServiceRequestLazyView,
};
use sigiro_otlp::common::v1::InstrumentationScopeLazyView;
use sigiro_otlp::lazy_oneof::{exemplar, metric::Data, number_data_point};
use sigiro_otlp::logs::v1::LogRecordLazyView;
use sigiro_otlp::metrics::v1::{
    ExemplarLazyView, ExponentialHistogramDataPointLazyView, HistogramDataPointLazyView,
    NumberDataPointLazyView,
};
use sigiro_otlp::resource::v1::ResourceLazyView;
use sigiro_otlp::trace::v1::{
    SpanLazyView,
    span::{EventLazyView, LinkLazyView},
};

use crate::attributes::{
    Attributes, Value, decode_attributes, write_double, write_hex, write_int, write_text,
};
use crate::span_values::SpanValueBuilders;
use crate::{timestamp_builder, timestamp_field};

#[inline]
fn nanos_to_micros(nanos: i64) -> i64 {
    time::Duration::nanoseconds(nanos).whole_microseconds() as i64
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputFormat {
    Protobuf,
    Json,
}

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("protobuf decode error: {0}")]
    Protobuf(#[from] sigiro_otlp::buffa::DecodeError),
    #[error("json decode error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("parse error: {0}")]
    Parse(String),
    #[error("unsupported payload: {0}")]
    Unsupported(String),
    #[error("{0}")]
    TooLarge(String),
    #[error("arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),
}

#[derive(Debug)]
pub struct MetricBatches {
    pub gauge: Option<RecordBatch>,
    pub sum: Option<RecordBatch>,
    pub histogram: Option<RecordBatch>,
    pub exp_histogram: Option<RecordBatch>,
    pub skipped: SkippedMetrics,
}

#[derive(Debug, Default)]
pub struct SkippedMetrics {
    pub(crate) summaries: usize,
    pub(crate) nan_values: usize,
    pub(crate) infinity_values: usize,
    pub(crate) missing_values: usize,
}

impl SkippedMetrics {
    pub fn total(&self) -> usize {
        self.summaries + self.nan_values + self.infinity_values + self.missing_values
    }

    pub fn message(&self) -> String {
        let mut reasons = Vec::new();
        if self.summaries > 0 {
            reasons.push(format!(
                "{} unsupported summary data points",
                self.summaries
            ));
        }
        if self.nan_values > 0 {
            reasons.push(format!("{} NaN values", self.nan_values));
        }
        if self.infinity_values > 0 {
            reasons.push(format!("{} infinite values", self.infinity_values));
        }
        if self.missing_values > 0 {
            reasons.push(format!(
                "{} data points missing a value",
                self.missing_values
            ));
        }
        reasons.join("; ")
    }
}

/// An ID of exactly `N` bytes, not all zero, as lowercase hex: the text [`crate::TraceId`] and
/// [`crate::SpanId`] accept, without allocating it for every row.
fn hex_id<const N: usize>(name: &str, id: &[u8]) -> Result<const_hex::Buffer<N>, DecodeError> {
    let id = <&[u8; N]>::try_from(id)
        .ok()
        .filter(|id| **id != [0; N])
        .ok_or_else(|| {
            DecodeError::Parse(format!("invalid {name}: expected {N} bytes, not all zero"))
        })?;
    let mut hex = const_hex::Buffer::new();
    hex.format(id);
    Ok(hex)
}

/// [`hex_id`], or `None` for an ID the sender left out.
fn optional_hex_id<const N: usize>(
    name: &str,
    id: &[u8],
) -> Result<Option<const_hex::Buffer<N>>, DecodeError> {
    if id.is_empty() {
        return Ok(None);
    }
    hex_id(name, id).map(Some)
}

/// The columns every row of one resource and scope shares, encoded once.
struct Origin {
    service_name: String,
    service_namespace: Option<String>,
    service_instance_id: Option<String>,
    resource_attributes: String,
    scope_name: Option<String>,
    scope_version: Option<String>,
    scope_attributes: String,
}

impl Origin {
    /// The resource's columns, read once however many scopes it has.
    fn new(resource: Option<&ResourceLazyView<'_>>) -> Result<Self, DecodeError> {
        let resource = match resource {
            Some(resource) => decode_attributes(&resource.attributes)?,
            None => Vec::new(),
        };
        let text = |name: &str| {
            resource.iter().find_map(|(key, value)| match value {
                Value::Str(text) if *key == name && !text.is_empty() => Some((*text).to_owned()),
                _ => None,
            })
        };
        Ok(Self {
            service_name: text("service.name").unwrap_or_else(|| UNKNOWN_SERVICE.to_owned()),
            service_namespace: text("service.namespace"),
            service_instance_id: text("service.instance.id"),
            resource_attributes: Attributes::new(resource).to_json(),
            scope_name: None,
            scope_version: None,
            scope_attributes: "{}".to_owned(),
        })
    }

    /// Move on to the resource's next scope.
    fn enter(
        &mut self,
        scope: Option<InstrumentationScopeLazyView<'_>>,
    ) -> Result<(), DecodeError> {
        self.scope_name = scope.as_ref().map(|s| s.name.to_owned());
        self.scope_version = scope.as_ref().map(|s| s.version.to_owned());
        self.scope_attributes = match &scope {
            Some(scope) => Attributes::decode(&scope.attributes)?.to_json(),
            None => "{}".to_owned(),
        };
        Ok(())
    }
}

pub struct TraceBuilders {
    /// Reused for each row's attributes.
    json: String,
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
    /// Set when large attribute values are split out (the native server);
    /// adds the `span_attribute_refs` column.
    values: Option<SpanValueBuilders>,
    span_attribute_refs: StringBuilder,
    /// Spans whose end came before their start, stored ending at their start.
    clamped_spans: usize,
}

impl TraceBuilders {
    fn new(split_values: bool) -> Self {
        Self {
            json: String::new(),
            values: split_values.then(SpanValueBuilders::default),
            clamped_spans: 0,
            span_attribute_refs: StringBuilder::new(),
            timestamp: timestamp_builder(),
            end_timestamp: timestamp_builder(),
            duration: Int64Builder::new(),
            trace_id: StringBuilder::new(),
            span_id: StringBuilder::new(),
            parent_span_id: StringBuilder::new(),
            trace_state: StringBuilder::new(),
            service_name: StringBuilder::new(),
            service_namespace: StringBuilder::new(),
            service_instance_id: StringBuilder::new(),
            span_name: StringBuilder::new(),
            span_kind: Int32Builder::new(),
            status_code: Int32Builder::new(),
            status_message: StringBuilder::new(),
            resource_attributes: StringBuilder::new(),
            scope_name: StringBuilder::new(),
            scope_version: StringBuilder::new(),
            scope_attributes: StringBuilder::new(),
            span_attributes: StringBuilder::new(),
            events_json: StringBuilder::new(),
            links_json: StringBuilder::new(),
            dropped_attributes_count: Int32Builder::new(),
            dropped_events_count: Int32Builder::new(),
            dropped_links_count: Int32Builder::new(),
            flags: Int32Builder::new(),
        }
    }

    fn append_span(&mut self, span: &SpanLazyView<'_>, origin: &Origin) -> Result<(), DecodeError> {
        let start = i64::try_from(span.start_time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: start_time_unix_nano {} exceeds i64::MAX",
                span.start_time_unix_nano
            ))
        })?;
        let end = i64::try_from(span.end_time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: end_time_unix_nano {} exceeds i64::MAX",
                span.end_time_unix_nano
            ))
        })?;

        if end < start {
            self.clamped_spans += 1;
        }
        let end = end.max(start);
        self.timestamp.append_value(nanos_to_micros(start));
        self.end_timestamp.append_value(nanos_to_micros(end));
        self.duration.append_value(nanos_to_micros(end - start));

        let trace_id = hex_id::<16>("trace_id", span.trace_id)?;
        let span_id = hex_id::<8>("span_id", span.span_id)?;
        let parent_span_id = optional_hex_id::<8>("parent_span_id", span.parent_span_id)?;
        self.trace_id.append_value(trace_id.as_str());
        self.span_id.append_value(span_id.as_str());
        self.parent_span_id
            .append_option(parent_span_id.as_ref().map(|id| id.as_str()));

        if span.trace_state.is_empty() {
            self.trace_state.append_null();
        } else {
            self.trace_state.append_value(span.trace_state);
        }

        self.service_name.append_value(&origin.service_name);
        self.service_namespace
            .append_option(origin.service_namespace.as_deref());
        self.service_instance_id
            .append_option(origin.service_instance_id.as_deref());

        if span.name.is_empty() {
            return Err(DecodeError::Parse(
                "span name is empty; every span must have a name describing the operation".into(),
            ));
        }
        self.span_name.append_value(span.name);
        self.span_kind.append_value(span.kind.to_i32());

        let status = span.status.get_or_default()?;
        self.status_code.append_value(status.code.to_i32());
        if status.message.is_empty() {
            self.status_message.append_null();
        } else {
            self.status_message.append_value(status.message);
        }

        self.resource_attributes
            .append_value(&origin.resource_attributes);
        self.scope_name.append_option(origin.scope_name.as_deref());
        self.scope_version
            .append_option(origin.scope_version.as_deref());
        self.scope_attributes.append_value(&origin.scope_attributes);
        let mut attributes = decode_attributes(&span.attributes)?;
        if let Some(values) = &mut self.values {
            let refs = values
                .split(&mut attributes, nanos_to_micros(start))
                .map_err(DecodeError::Json)?;
            self.span_attribute_refs.append_option(refs);
        }
        self.json.clear();
        Attributes::new(attributes).write_json(&mut self.json);
        self.span_attributes.append_value(&self.json);

        self.events_json.append_value(events_to_json(&span.events)?);
        self.links_json.append_value(links_to_json(&span.links)?);

        self.dropped_attributes_count
            .append_value(span.dropped_attributes_count as i32);
        self.dropped_events_count
            .append_value(span.dropped_events_count as i32);
        self.dropped_links_count
            .append_value(span.dropped_links_count as i32);
        self.flags.append_value(span.flags as i32);

        Ok(())
    }

    fn finish_with_values(mut self) -> Result<(RecordBatch, Option<RecordBatch>), ArrowError> {
        let mut schema = traces_schema();
        let mut arrays: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.end_timestamp.finish()),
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
        ];
        let values = match self.values {
            None => None,
            Some(values) => {
                schema = with_refs_column(schema);
                arrays.push(Arc::new(self.span_attribute_refs.finish()));
                Some(values.finish()?)
            }
        };
        Ok((RecordBatch::try_new(Arc::new(schema), arrays)?, values))
    }
}

fn with_refs_column(schema: Schema) -> Schema {
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new("span_attribute_refs", DataType::Utf8, true));
    Schema::new(fields)
}

pub fn transform_traces(bytes: &[u8], format: InputFormat) -> Result<RecordBatch, DecodeError> {
    let (spans, _) = decode_traces(bytes, format, false)?.finish_with_values()?;
    Ok(spans)
}

pub fn transform_logs(
    bytes: &[u8],
    format: InputFormat,
) -> Result<(RecordBatch, u64), DecodeError> {
    let from_json;
    let request: ExportLogsServiceRequestLazyView<'_> = decode(match format {
        InputFormat::Protobuf => bytes,
        InputFormat::Json => {
            from_json = crate::json::logs(bytes)?;
            &from_json
        }
    })?;
    let mut builders = LogBuilders::new();
    let mut rejected = 0;
    for resource_logs in &request.resource_logs {
        let resource_logs = resource_logs?;
        let mut origin = Origin::new(resource_logs.resource.get()?.as_ref())?;
        for scope_logs in &resource_logs.scope_logs {
            let scope_logs = scope_logs?;
            origin.enter(scope_logs.scope.get()?)?;
            for log in &scope_logs.log_records {
                match builders.append_log(&log?, &origin) {
                    Ok(()) => {}
                    Err(DecodeError::Protobuf(error)) => return Err(error.into()),
                    Err(error) => {
                        rejected += 1;
                        tracing::debug!("skipping unusable log record: {error}");
                    }
                }
            }
        }
    }
    Ok((builders.finish()?, rejected))
}

/// Read a request without copying it. Its size was limited when it was received, and what decoding
/// allocates is proportional to that, so buffa's own limit on repeated fields is lifted: it would
/// refuse large but valid requests.
pub(crate) fn decode<'a, M: LazyMessageView<'a>>(request: &'a [u8]) -> Result<M, DecodeError> {
    Ok(DecodeOptions::new()
        .with_element_memory_limit(usize::MAX)
        .decode_lazy_view(request)?)
}

fn decode_traces(
    bytes: &[u8],
    format: InputFormat,
    split_values: bool,
) -> Result<TraceBuilders, DecodeError> {
    let from_json;
    let request: ExportTraceServiceRequestLazyView<'_> = decode(match format {
        InputFormat::Protobuf => bytes,
        InputFormat::Json => {
            from_json = crate::json::traces(bytes)?;
            &from_json
        }
    })?;
    let mut builders = TraceBuilders::new(split_values);
    for resource_spans in &request.resource_spans {
        let resource_spans = resource_spans?;
        let mut origin = Origin::new(resource_spans.resource.get()?.as_ref())?;
        for scope_spans in &resource_spans.scope_spans {
            let scope_spans = scope_spans?;
            origin.enter(scope_spans.scope.get()?)?;
            for span in &scope_spans.spans {
                builders.append_span(&span?, &origin)?;
            }
        }
    }
    Ok(builders)
}

/// Spans with large attribute values moved to `values`; see [`crate::span_values`].
#[derive(Debug)]
pub struct SplitTraces {
    pub spans: RecordBatch,
    pub values: RecordBatch,
    /// Spans that ended before they started. Clock skew between a span's
    /// start and end is common, so they are kept with a duration of 0.
    pub clamped_spans: usize,
}

/// Like [`transform_traces`], but attribute values of at least
/// [`crate::span_values::LARGE_VALUE_BYTES`] go to `sigiro_span_values` rows and
/// the spans gain a `span_attribute_refs` column pointing at them.
pub fn transform_traces_split(
    bytes: &[u8],
    format: InputFormat,
) -> Result<SplitTraces, DecodeError> {
    let builders = decode_traces(bytes, format, true)?;
    let clamped_spans = builders.clamped_spans;
    let (spans, values) = builders.finish_with_values()?;
    Ok(SplitTraces {
        spans,
        values: values.expect("split builders produce values"),
        clamped_spans,
    })
}

pub fn transform_metrics(bytes: &[u8], format: InputFormat) -> Result<MetricBatches, DecodeError> {
    let from_json;
    let request: ExportMetricsServiceRequestLazyView<'_> = decode(match format {
        InputFormat::Protobuf => bytes,
        InputFormat::Json => {
            from_json = crate::json::metrics(bytes)?;
            &from_json
        }
    })?;
    let mut gauge = GaugeBuilders::new();
    let mut sum = SumBuilders::new();
    let mut histogram = HistogramBuilders::new();
    let mut exp_histogram = ExpHistogramBuilders::new();
    let mut skipped = SkippedMetrics::default();

    for resource_metrics in &request.resource_metrics {
        let resource_metrics = resource_metrics?;
        let mut origin = Origin::new(resource_metrics.resource.get()?.as_ref())?;
        for scope_metrics in &resource_metrics.scope_metrics {
            let scope_metrics = scope_metrics?;
            origin.enter(scope_metrics.scope.get()?)?;
            for metric in &scope_metrics.metrics {
                let metric = metric?;
                let ctx = MetricContext {
                    name: metric.name,
                    description: metric.description,
                    unit: metric.unit,
                    origin: &origin,
                };
                match &metric.data {
                    Some(Data::Gauge(data)) => {
                        for point in &data.get_or_default()?.data_points {
                            let point = point?;
                            if !gauge.append(&point, &ctx)? {
                                track_skipped_value(&point.value, &mut skipped);
                            }
                        }
                    }
                    Some(Data::Sum(data)) => {
                        let data = data.get_or_default()?;
                        let temporality = data.aggregation_temporality.to_i32();
                        for point in &data.data_points {
                            let point = point?;
                            if !sum.append(&point, &ctx, temporality, data.is_monotonic)? {
                                track_skipped_value(&point.value, &mut skipped);
                            }
                        }
                    }
                    Some(Data::Histogram(data)) => {
                        let data = data.get_or_default()?;
                        let temporality = data.aggregation_temporality.to_i32();
                        for point in &data.data_points {
                            histogram.append(&point?, &ctx, temporality)?;
                        }
                    }
                    Some(Data::ExponentialHistogram(data)) => {
                        let data = data.get_or_default()?;
                        let temporality = data.aggregation_temporality.to_i32();
                        for point in &data.data_points {
                            exp_histogram.append(&point?, &ctx, temporality)?;
                        }
                    }
                    Some(Data::Summary(data)) => {
                        skipped.summaries += data.get_or_default()?.data_points.len();
                    }
                    None => {}
                }
            }
        }
    }

    Ok(MetricBatches {
        gauge: gauge.finish()?,
        sum: sum.finish()?,
        histogram: histogram.finish()?,
        exp_histogram: exp_histogram.finish()?,
        skipped,
    })
}

fn track_skipped_value(value: &Option<number_data_point::Value>, skipped: &mut SkippedMetrics) {
    match value {
        Some(number_data_point::Value::AsDouble(d)) if d.is_nan() => skipped.nan_values += 1,
        Some(number_data_point::Value::AsDouble(d)) if d.is_infinite() => {
            skipped.infinity_values += 1
        }
        None => skipped.missing_values += 1,
        _ => {}
    }
}

fn traces_schema() -> Schema {
    Schema::new(vec![
        timestamp_field("timestamp"),
        timestamp_field("end_timestamp"),
        Field::new("duration", DataType::Int64, false),
        Field::new("trace_id", DataType::Utf8, true),
        Field::new("span_id", DataType::Utf8, true),
        Field::new("parent_span_id", DataType::Utf8, true),
        Field::new("trace_state", DataType::Utf8, true),
        Field::new("service_name", DataType::Utf8, false),
        Field::new("service_namespace", DataType::Utf8, true),
        Field::new("service_instance_id", DataType::Utf8, true),
        Field::new("span_name", DataType::Utf8, false),
        Field::new("span_kind", DataType::Int32, false),
        Field::new("status_code", DataType::Int32, false),
        Field::new("status_message", DataType::Utf8, true),
        Field::new("resource_attributes", DataType::Utf8, true),
        Field::new("scope_name", DataType::Utf8, true),
        Field::new("scope_version", DataType::Utf8, true),
        Field::new("scope_attributes", DataType::Utf8, true),
        Field::new("span_attributes", DataType::Utf8, true),
        Field::new("events_json", DataType::Utf8, true),
        Field::new("links_json", DataType::Utf8, true),
        Field::new("dropped_attributes_count", DataType::Int32, true),
        Field::new("dropped_events_count", DataType::Int32, true),
        Field::new("dropped_links_count", DataType::Int32, true),
        Field::new("flags", DataType::Int32, true),
    ])
}

fn logs_schema() -> Schema {
    Schema::new(vec![
        timestamp_field("timestamp"),
        timestamp_field("observed_timestamp"),
        Field::new("trace_id", DataType::Utf8, true),
        Field::new("span_id", DataType::Utf8, true),
        Field::new("event_name", DataType::Utf8, false),
        Field::new("service_name", DataType::Utf8, false),
        Field::new("service_namespace", DataType::Utf8, true),
        Field::new("service_instance_id", DataType::Utf8, true),
        Field::new("severity_number", DataType::Int32, false),
        Field::new("severity_text", DataType::Utf8, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("resource_attributes", DataType::Utf8, true),
        Field::new("scope_name", DataType::Utf8, true),
        Field::new("scope_version", DataType::Utf8, true),
        Field::new("scope_attributes", DataType::Utf8, true),
        Field::new("log_attributes", DataType::Utf8, true),
    ])
}

fn gauge_schema() -> Schema {
    Schema::new(vec![
        timestamp_field("timestamp"),
        timestamp_field("start_timestamp"),
        Field::new("metric_name", DataType::Utf8, false),
        Field::new("metric_description", DataType::Utf8, false),
        Field::new("metric_unit", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("service_name", DataType::Utf8, false),
        Field::new("service_namespace", DataType::Utf8, true),
        Field::new("service_instance_id", DataType::Utf8, true),
        Field::new("resource_attributes", DataType::Utf8, true),
        Field::new("scope_name", DataType::Utf8, true),
        Field::new("scope_version", DataType::Utf8, true),
        Field::new("scope_attributes", DataType::Utf8, true),
        Field::new("metric_attributes", DataType::Utf8, true),
        Field::new("flags", DataType::Int32, true),
        Field::new("exemplars_json", DataType::Utf8, true),
    ])
}

fn sum_schema() -> Schema {
    Schema::new(vec![
        timestamp_field("timestamp"),
        timestamp_field("start_timestamp"),
        Field::new("metric_name", DataType::Utf8, false),
        Field::new("metric_description", DataType::Utf8, false),
        Field::new("metric_unit", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("service_name", DataType::Utf8, false),
        Field::new("service_namespace", DataType::Utf8, true),
        Field::new("service_instance_id", DataType::Utf8, true),
        Field::new("resource_attributes", DataType::Utf8, true),
        Field::new("scope_name", DataType::Utf8, true),
        Field::new("scope_version", DataType::Utf8, true),
        Field::new("scope_attributes", DataType::Utf8, true),
        Field::new("metric_attributes", DataType::Utf8, true),
        Field::new("flags", DataType::Int32, true),
        Field::new("exemplars_json", DataType::Utf8, true),
        Field::new("aggregation_temporality", DataType::Int32, false),
        Field::new("is_monotonic", DataType::Boolean, false),
    ])
}

fn histogram_schema() -> Schema {
    Schema::new(vec![
        timestamp_field("timestamp"),
        timestamp_field("start_timestamp"),
        Field::new("metric_name", DataType::Utf8, false),
        Field::new("metric_description", DataType::Utf8, false),
        Field::new("metric_unit", DataType::Utf8, false),
        Field::new("count", DataType::Int64, false),
        Field::new("sum", DataType::Float64, true),
        Field::new("min", DataType::Float64, true),
        Field::new("max", DataType::Float64, true),
        Field::new("bucket_counts", DataType::Utf8, false),
        Field::new("explicit_bounds", DataType::Utf8, false),
        Field::new("service_name", DataType::Utf8, false),
        Field::new("service_namespace", DataType::Utf8, true),
        Field::new("service_instance_id", DataType::Utf8, true),
        Field::new("resource_attributes", DataType::Utf8, true),
        Field::new("scope_name", DataType::Utf8, true),
        Field::new("scope_version", DataType::Utf8, true),
        Field::new("scope_attributes", DataType::Utf8, true),
        Field::new("metric_attributes", DataType::Utf8, true),
        Field::new("flags", DataType::Int32, true),
        Field::new("exemplars_json", DataType::Utf8, true),
        Field::new("aggregation_temporality", DataType::Int32, false),
    ])
}

fn exp_histogram_schema() -> Schema {
    Schema::new(vec![
        timestamp_field("timestamp"),
        timestamp_field("start_timestamp"),
        Field::new("metric_name", DataType::Utf8, false),
        Field::new("metric_description", DataType::Utf8, false),
        Field::new("metric_unit", DataType::Utf8, false),
        Field::new("count", DataType::Int64, false),
        Field::new("sum", DataType::Float64, true),
        Field::new("min", DataType::Float64, true),
        Field::new("max", DataType::Float64, true),
        Field::new("scale", DataType::Int32, false),
        Field::new("zero_count", DataType::Int64, false),
        Field::new("zero_threshold", DataType::Float64, false),
        Field::new("positive_offset", DataType::Int32, true),
        Field::new("positive_bucket_counts", DataType::Utf8, false),
        Field::new("negative_offset", DataType::Int32, true),
        Field::new("negative_bucket_counts", DataType::Utf8, false),
        Field::new("service_name", DataType::Utf8, false),
        Field::new("service_namespace", DataType::Utf8, true),
        Field::new("service_instance_id", DataType::Utf8, true),
        Field::new("resource_attributes", DataType::Utf8, true),
        Field::new("scope_name", DataType::Utf8, true),
        Field::new("scope_version", DataType::Utf8, true),
        Field::new("scope_attributes", DataType::Utf8, true),
        Field::new("metric_attributes", DataType::Utf8, true),
        Field::new("flags", DataType::Int32, true),
        Field::new("exemplars_json", DataType::Utf8, true),
        Field::new("aggregation_temporality", DataType::Int32, false),
    ])
}

/// What OTel SDKs report when the application sets no `service.name`.
///
/// It is what a row gets when its resource has no `service.name`, or an empty one, whatever the
/// signal. A placeholder such as `unknown_service:python3` is kept as sent because it names the
/// process. Telemetry is never dropped for its service name, and no row has an empty one.
pub(crate) const UNKNOWN_SERVICE: &str = "unknown_service";

/// JSON for a list of messages, or `[]` without decoding anything when there are none.
fn list_to_json<'a, V: LazyMessageView<'a>>(
    messages: &LazyRepeatedView<'a, V>,
    write: impl Fn(V, &mut String) -> Result<(), DecodeError>,
) -> Result<String, DecodeError> {
    let mut out = "[".to_owned();
    for (index, message) in messages.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        write(message?, &mut out)?;
    }
    out.push(']');
    Ok(out)
}

fn events_to_json<'a>(
    events: &LazyRepeatedView<'a, EventLazyView<'a>>,
) -> Result<String, DecodeError> {
    list_to_json(events, |event, out| {
        out.push_str(r#"{"attributes":"#);
        Attributes::decode(&event.attributes)?.write_json(out);
        out.push_str(r#","name":"#);
        write_text(event.name, out);
        out.push_str(r#","time_unix_nano":"#);
        write_int(event.time_unix_nano, out);
        out.push('}');
        Ok(())
    })
}

fn links_to_json<'a>(
    links: &LazyRepeatedView<'a, LinkLazyView<'a>>,
) -> Result<String, DecodeError> {
    list_to_json(links, |link, out| {
        out.push_str(r#"{"attributes":"#);
        Attributes::decode(&link.attributes)?.write_json(out);
        out.push_str(r#","span_id":"#);
        write_hex(link.span_id, out);
        out.push_str(r#","trace_id":"#);
        write_hex(link.trace_id, out);
        out.push_str(r#","trace_state":"#);
        write_text(link.trace_state, out);
        out.push('}');
        Ok(())
    })
}

fn exemplars_to_json<'a>(
    exemplars: &LazyRepeatedView<'a, ExemplarLazyView<'a>>,
) -> Result<String, DecodeError> {
    list_to_json(exemplars, |exemplar, out| {
        out.push_str(r#"{"filtered_attributes":"#);
        Attributes::decode(&exemplar.filtered_attributes)?.write_json(out);
        out.push_str(r#","span_id":"#);
        write_hex(exemplar.span_id, out);
        out.push_str(r#","time_unix_nano":"#);
        write_int(exemplar.time_unix_nano, out);
        out.push_str(r#","trace_id":"#);
        write_hex(exemplar.trace_id, out);
        out.push_str(r#","value":"#);
        match exemplar.value {
            None => out.push_str("null"),
            Some(exemplar::Value::AsInt(i)) => write_int(i, out),
            Some(exemplar::Value::AsDouble(d)) if d.is_finite() => write_double(d, out),
            Some(exemplar::Value::AsDouble(_)) => out.push('0'),
        }
        out.push('}');
        Ok(())
    })
}

pub struct LogBuilders {
    /// Reused for each row's attributes.
    json: String,
    timestamp: TimestampMicrosecondBuilder,
    observed_timestamp: TimestampMicrosecondBuilder,
    trace_id: StringBuilder,
    span_id: StringBuilder,
    event_name: StringBuilder,
    service_name: StringBuilder,
    service_namespace: StringBuilder,
    service_instance_id: StringBuilder,
    severity_number: Int32Builder,
    severity_text: StringBuilder,
    body: StringBuilder,
    resource_attributes: StringBuilder,
    scope_name: StringBuilder,
    scope_version: StringBuilder,
    scope_attributes: StringBuilder,
    log_attributes: StringBuilder,
}

impl LogBuilders {
    pub(crate) fn new() -> Self {
        Self {
            json: String::new(),
            timestamp: timestamp_builder(),
            observed_timestamp: timestamp_builder(),
            trace_id: StringBuilder::new(),
            span_id: StringBuilder::new(),
            event_name: StringBuilder::new(),
            service_name: StringBuilder::new(),
            service_namespace: StringBuilder::new(),
            service_instance_id: StringBuilder::new(),
            severity_number: Int32Builder::new(),
            severity_text: StringBuilder::new(),
            body: StringBuilder::new(),
            resource_attributes: StringBuilder::new(),
            scope_name: StringBuilder::new(),
            scope_version: StringBuilder::new(),
            scope_attributes: StringBuilder::new(),
            log_attributes: StringBuilder::new(),
        }
    }

    /// Everything that can fail comes before the first column, so a skipped record leaves no trace.
    fn append_log(
        &mut self,
        log: &LogRecordLazyView<'_>,
        origin: &Origin,
    ) -> Result<(), DecodeError> {
        let time = i64::try_from(log.time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: time_unix_nano {} exceeds i64::MAX",
                log.time_unix_nano
            ))
        })?;
        let observed = i64::try_from(log.observed_time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: observed_time_unix_nano {} exceeds i64::MAX",
                log.observed_time_unix_nano
            ))
        })?;
        let timestamp = if time == 0 && observed != 0 {
            observed
        } else {
            time
        };

        let trace_id = optional_hex_id::<16>("trace_id", log.trace_id)?;
        let span_id = optional_hex_id::<8>("span_id", log.span_id)?;
        let attributes = Attributes::decode(&log.attributes)?;
        let body = match Value::scalar(&log.body) {
            Some(body) => Some(Some(body)),
            None => match log.body.get()? {
                Some(body) if body.value.is_some() => Some(Value::decode(&body)?),
                _ => None,
            },
        };
        let body = match body {
            None => Cow::Borrowed(""),
            Some(None) => Cow::Borrowed("null"),
            Some(Some(Value::Str(text))) => Cow::Borrowed(text),
            Some(Some(value)) => {
                let mut json = String::new();
                value.write_json(&mut json);
                Cow::Owned(json)
            }
        };

        self.timestamp.append_value(nanos_to_micros(timestamp));
        self.observed_timestamp
            .append_value(nanos_to_micros(observed));
        self.trace_id
            .append_option(trace_id.as_ref().map(|id| id.as_str()));
        self.span_id
            .append_option(span_id.as_ref().map(|id| id.as_str()));

        self.event_name.append_value(log.event_name);
        self.service_name.append_value(&origin.service_name);
        self.service_namespace
            .append_option(origin.service_namespace.as_deref());
        self.service_instance_id
            .append_option(origin.service_instance_id.as_deref());

        self.severity_number
            .append_value(log.severity_number.to_i32());
        self.severity_text.append_value(log.severity_text);
        self.body.append_value(body);

        self.resource_attributes
            .append_value(&origin.resource_attributes);
        self.scope_name.append_option(origin.scope_name.as_deref());
        self.scope_version
            .append_option(origin.scope_version.as_deref());
        self.scope_attributes.append_value(&origin.scope_attributes);
        self.json.clear();
        attributes.write_json(&mut self.json);
        self.log_attributes.append_value(&self.json);

        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<RecordBatch, ArrowError> {
        let schema = logs_schema();
        let arrays: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.observed_timestamp.finish()),
            Arc::new(self.trace_id.finish()),
            Arc::new(self.span_id.finish()),
            Arc::new(self.event_name.finish()),
            Arc::new(self.service_name.finish()),
            Arc::new(self.service_namespace.finish()),
            Arc::new(self.service_instance_id.finish()),
            Arc::new(self.severity_number.finish()),
            Arc::new(self.severity_text.finish()),
            Arc::new(self.body.finish()),
            Arc::new(self.resource_attributes.finish()),
            Arc::new(self.scope_name.finish()),
            Arc::new(self.scope_version.finish()),
            Arc::new(self.scope_attributes.finish()),
            Arc::new(self.log_attributes.finish()),
        ];
        RecordBatch::try_new(Arc::new(schema), arrays)
    }
}

impl Default for LogBuilders {
    fn default() -> Self {
        Self::new()
    }
}

struct MetricContext<'a> {
    name: &'a str,
    description: &'a str,
    unit: &'a str,
    origin: &'a Origin,
}

struct GaugeBuilders {
    timestamp: TimestampMicrosecondBuilder,
    start_timestamp: TimestampMicrosecondBuilder,
    metric_name: StringBuilder,
    metric_description: StringBuilder,
    metric_unit: StringBuilder,
    value: Float64Builder,
    service_name: StringBuilder,
    service_namespace: StringBuilder,
    service_instance_id: StringBuilder,
    resource_attributes: StringBuilder,
    scope_name: StringBuilder,
    scope_version: StringBuilder,
    scope_attributes: StringBuilder,
    metric_attributes: StringBuilder,
    flags: Int32Builder,
    exemplars_json: StringBuilder,
}

impl GaugeBuilders {
    fn new() -> Self {
        Self {
            timestamp: timestamp_builder(),
            start_timestamp: timestamp_builder(),
            metric_name: StringBuilder::new(),
            metric_description: StringBuilder::new(),
            metric_unit: StringBuilder::new(),
            value: Float64Builder::new(),
            service_name: StringBuilder::new(),
            service_namespace: StringBuilder::new(),
            service_instance_id: StringBuilder::new(),
            resource_attributes: StringBuilder::new(),
            scope_name: StringBuilder::new(),
            scope_version: StringBuilder::new(),
            scope_attributes: StringBuilder::new(),
            metric_attributes: StringBuilder::new(),
            flags: Int32Builder::new(),
            exemplars_json: StringBuilder::new(),
        }
    }

    fn append(
        &mut self,
        point: &NumberDataPointLazyView<'_>,
        ctx: &MetricContext<'_>,
    ) -> Result<bool, DecodeError> {
        let val = match &point.value {
            Some(number_data_point::Value::AsInt(i)) => *i as f64,
            Some(number_data_point::Value::AsDouble(d)) => {
                if d.is_nan() || d.is_infinite() {
                    return Ok(false);
                }
                *d
            }
            None => return Ok(false),
        };

        let time = i64::try_from(point.time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: time_unix_nano {}",
                point.time_unix_nano
            ))
        })?;
        let start = i64::try_from(point.start_time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: start_time_unix_nano {}",
                point.start_time_unix_nano
            ))
        })?;

        self.timestamp.append_value(nanos_to_micros(time));
        self.start_timestamp.append_value(nanos_to_micros(start));
        self.metric_name.append_value(ctx.name);
        self.metric_description.append_value(ctx.description);
        self.metric_unit.append_value(ctx.unit);
        self.value.append_value(val);

        let origin = ctx.origin;
        self.service_name.append_value(&origin.service_name);
        self.service_namespace
            .append_option(origin.service_namespace.as_deref());
        self.service_instance_id
            .append_option(origin.service_instance_id.as_deref());
        self.resource_attributes
            .append_value(&origin.resource_attributes);
        self.scope_name.append_option(origin.scope_name.as_deref());
        self.scope_version
            .append_option(origin.scope_version.as_deref());
        self.scope_attributes.append_value(&origin.scope_attributes);
        self.metric_attributes
            .append_value(Attributes::decode(&point.attributes)?.to_json());
        self.flags.append_value(point.flags as i32);
        self.exemplars_json
            .append_value(exemplars_to_json(&point.exemplars)?);

        Ok(true)
    }

    fn finish(mut self) -> Result<Option<RecordBatch>, ArrowError> {
        let metric_name = self.metric_name.finish();
        if metric_name.len() == 0 {
            return Ok(None);
        }
        let schema = gauge_schema();
        let arrays: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.start_timestamp.finish()),
            Arc::new(metric_name),
            Arc::new(self.metric_description.finish()),
            Arc::new(self.metric_unit.finish()),
            Arc::new(self.value.finish()),
            Arc::new(self.service_name.finish()),
            Arc::new(self.service_namespace.finish()),
            Arc::new(self.service_instance_id.finish()),
            Arc::new(self.resource_attributes.finish()),
            Arc::new(self.scope_name.finish()),
            Arc::new(self.scope_version.finish()),
            Arc::new(self.scope_attributes.finish()),
            Arc::new(self.metric_attributes.finish()),
            Arc::new(self.flags.finish()),
            Arc::new(self.exemplars_json.finish()),
        ];
        Ok(Some(RecordBatch::try_new(Arc::new(schema), arrays)?))
    }
}

struct SumBuilders {
    timestamp: TimestampMicrosecondBuilder,
    start_timestamp: TimestampMicrosecondBuilder,
    metric_name: StringBuilder,
    metric_description: StringBuilder,
    metric_unit: StringBuilder,
    value: Float64Builder,
    service_name: StringBuilder,
    service_namespace: StringBuilder,
    service_instance_id: StringBuilder,
    resource_attributes: StringBuilder,
    scope_name: StringBuilder,
    scope_version: StringBuilder,
    scope_attributes: StringBuilder,
    metric_attributes: StringBuilder,
    flags: Int32Builder,
    exemplars_json: StringBuilder,
    aggregation_temporality: Int32Builder,
    is_monotonic: arrow::array::BooleanBuilder,
}

impl SumBuilders {
    fn new() -> Self {
        Self {
            timestamp: timestamp_builder(),
            start_timestamp: timestamp_builder(),
            metric_name: StringBuilder::new(),
            metric_description: StringBuilder::new(),
            metric_unit: StringBuilder::new(),
            value: Float64Builder::new(),
            service_name: StringBuilder::new(),
            service_namespace: StringBuilder::new(),
            service_instance_id: StringBuilder::new(),
            resource_attributes: StringBuilder::new(),
            scope_name: StringBuilder::new(),
            scope_version: StringBuilder::new(),
            scope_attributes: StringBuilder::new(),
            metric_attributes: StringBuilder::new(),
            flags: Int32Builder::new(),
            exemplars_json: StringBuilder::new(),
            aggregation_temporality: Int32Builder::new(),
            is_monotonic: arrow::array::BooleanBuilder::new(),
        }
    }

    fn append(
        &mut self,
        point: &NumberDataPointLazyView<'_>,
        ctx: &MetricContext<'_>,
        temporality: i32,
        monotonic: bool,
    ) -> Result<bool, DecodeError> {
        let val = match &point.value {
            Some(number_data_point::Value::AsInt(i)) => *i as f64,
            Some(number_data_point::Value::AsDouble(d)) => {
                if d.is_nan() || d.is_infinite() {
                    return Ok(false);
                }
                *d
            }
            None => return Ok(false),
        };

        let time = i64::try_from(point.time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: time_unix_nano {}",
                point.time_unix_nano
            ))
        })?;
        let start = i64::try_from(point.start_time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: start_time_unix_nano {}",
                point.start_time_unix_nano
            ))
        })?;

        self.timestamp.append_value(nanos_to_micros(time));
        self.start_timestamp.append_value(nanos_to_micros(start));
        self.metric_name.append_value(ctx.name);
        self.metric_description.append_value(ctx.description);
        self.metric_unit.append_value(ctx.unit);
        self.value.append_value(val);

        let origin = ctx.origin;
        self.service_name.append_value(&origin.service_name);
        self.service_namespace
            .append_option(origin.service_namespace.as_deref());
        self.service_instance_id
            .append_option(origin.service_instance_id.as_deref());
        self.resource_attributes
            .append_value(&origin.resource_attributes);
        self.scope_name.append_option(origin.scope_name.as_deref());
        self.scope_version
            .append_option(origin.scope_version.as_deref());
        self.scope_attributes.append_value(&origin.scope_attributes);
        self.metric_attributes
            .append_value(Attributes::decode(&point.attributes)?.to_json());
        self.flags.append_value(point.flags as i32);
        self.exemplars_json
            .append_value(exemplars_to_json(&point.exemplars)?);
        self.aggregation_temporality.append_value(temporality);
        self.is_monotonic.append_value(monotonic);

        Ok(true)
    }

    fn finish(mut self) -> Result<Option<RecordBatch>, ArrowError> {
        let metric_name = self.metric_name.finish();
        if metric_name.len() == 0 {
            return Ok(None);
        }
        let schema = sum_schema();
        let arrays: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.start_timestamp.finish()),
            Arc::new(metric_name),
            Arc::new(self.metric_description.finish()),
            Arc::new(self.metric_unit.finish()),
            Arc::new(self.value.finish()),
            Arc::new(self.service_name.finish()),
            Arc::new(self.service_namespace.finish()),
            Arc::new(self.service_instance_id.finish()),
            Arc::new(self.resource_attributes.finish()),
            Arc::new(self.scope_name.finish()),
            Arc::new(self.scope_version.finish()),
            Arc::new(self.scope_attributes.finish()),
            Arc::new(self.metric_attributes.finish()),
            Arc::new(self.flags.finish()),
            Arc::new(self.exemplars_json.finish()),
            Arc::new(self.aggregation_temporality.finish()),
            Arc::new(self.is_monotonic.finish()),
        ];
        Ok(Some(RecordBatch::try_new(Arc::new(schema), arrays)?))
    }
}

struct HistogramBuilders {
    timestamp: TimestampMicrosecondBuilder,
    start_timestamp: TimestampMicrosecondBuilder,
    metric_name: StringBuilder,
    metric_description: StringBuilder,
    metric_unit: StringBuilder,
    count: Int64Builder,
    sum: Float64Builder,
    min: Float64Builder,
    max: Float64Builder,
    bucket_counts: StringBuilder,
    explicit_bounds: StringBuilder,
    service_name: StringBuilder,
    service_namespace: StringBuilder,
    service_instance_id: StringBuilder,
    resource_attributes: StringBuilder,
    scope_name: StringBuilder,
    scope_version: StringBuilder,
    scope_attributes: StringBuilder,
    metric_attributes: StringBuilder,
    flags: Int32Builder,
    exemplars_json: StringBuilder,
    aggregation_temporality: Int32Builder,
}

impl HistogramBuilders {
    fn new() -> Self {
        Self {
            timestamp: timestamp_builder(),
            start_timestamp: timestamp_builder(),
            metric_name: StringBuilder::new(),
            metric_description: StringBuilder::new(),
            metric_unit: StringBuilder::new(),
            count: Int64Builder::new(),
            sum: Float64Builder::new(),
            min: Float64Builder::new(),
            max: Float64Builder::new(),
            bucket_counts: StringBuilder::new(),
            explicit_bounds: StringBuilder::new(),
            service_name: StringBuilder::new(),
            service_namespace: StringBuilder::new(),
            service_instance_id: StringBuilder::new(),
            resource_attributes: StringBuilder::new(),
            scope_name: StringBuilder::new(),
            scope_version: StringBuilder::new(),
            scope_attributes: StringBuilder::new(),
            metric_attributes: StringBuilder::new(),
            flags: Int32Builder::new(),
            exemplars_json: StringBuilder::new(),
            aggregation_temporality: Int32Builder::new(),
        }
    }

    fn append(
        &mut self,
        point: &HistogramDataPointLazyView<'_>,
        ctx: &MetricContext<'_>,
        temporality: i32,
    ) -> Result<(), DecodeError> {
        let time = i64::try_from(point.time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: time_unix_nano {}",
                point.time_unix_nano
            ))
        })?;
        let start = i64::try_from(point.start_time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: start_time_unix_nano {}",
                point.start_time_unix_nano
            ))
        })?;

        self.timestamp.append_value(nanos_to_micros(time));
        self.start_timestamp.append_value(nanos_to_micros(start));
        self.metric_name.append_value(ctx.name);
        self.metric_description.append_value(ctx.description);
        self.metric_unit.append_value(ctx.unit);
        self.count.append_value(point.count as i64);

        if let Some(s) = point.sum {
            self.sum.append_value(s);
        } else {
            self.sum.append_null();
        }
        if let Some(m) = point.min {
            self.min.append_value(m);
        } else {
            self.min.append_null();
        }
        if let Some(m) = point.max {
            self.max.append_value(m);
        } else {
            self.max.append_null();
        }

        self.bucket_counts.append_value(
            serde_json::to_string(&point.bucket_counts[..]).unwrap_or_else(|_| "[]".into()),
        );
        self.explicit_bounds.append_value(
            serde_json::to_string(&point.explicit_bounds[..]).unwrap_or_else(|_| "[]".into()),
        );

        let origin = ctx.origin;
        self.service_name.append_value(&origin.service_name);
        self.service_namespace
            .append_option(origin.service_namespace.as_deref());
        self.service_instance_id
            .append_option(origin.service_instance_id.as_deref());
        self.resource_attributes
            .append_value(&origin.resource_attributes);
        self.scope_name.append_option(origin.scope_name.as_deref());
        self.scope_version
            .append_option(origin.scope_version.as_deref());
        self.scope_attributes.append_value(&origin.scope_attributes);
        self.metric_attributes
            .append_value(Attributes::decode(&point.attributes)?.to_json());
        self.flags.append_value(point.flags as i32);
        self.exemplars_json
            .append_value(exemplars_to_json(&point.exemplars)?);
        self.aggregation_temporality.append_value(temporality);

        Ok(())
    }

    fn finish(mut self) -> Result<Option<RecordBatch>, ArrowError> {
        let metric_name = self.metric_name.finish();
        if metric_name.len() == 0 {
            return Ok(None);
        }
        let schema = histogram_schema();
        let arrays: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.start_timestamp.finish()),
            Arc::new(metric_name),
            Arc::new(self.metric_description.finish()),
            Arc::new(self.metric_unit.finish()),
            Arc::new(self.count.finish()),
            Arc::new(self.sum.finish()),
            Arc::new(self.min.finish()),
            Arc::new(self.max.finish()),
            Arc::new(self.bucket_counts.finish()),
            Arc::new(self.explicit_bounds.finish()),
            Arc::new(self.service_name.finish()),
            Arc::new(self.service_namespace.finish()),
            Arc::new(self.service_instance_id.finish()),
            Arc::new(self.resource_attributes.finish()),
            Arc::new(self.scope_name.finish()),
            Arc::new(self.scope_version.finish()),
            Arc::new(self.scope_attributes.finish()),
            Arc::new(self.metric_attributes.finish()),
            Arc::new(self.flags.finish()),
            Arc::new(self.exemplars_json.finish()),
            Arc::new(self.aggregation_temporality.finish()),
        ];
        Ok(Some(RecordBatch::try_new(Arc::new(schema), arrays)?))
    }
}

struct ExpHistogramBuilders {
    timestamp: TimestampMicrosecondBuilder,
    start_timestamp: TimestampMicrosecondBuilder,
    metric_name: StringBuilder,
    metric_description: StringBuilder,
    metric_unit: StringBuilder,
    count: Int64Builder,
    sum: Float64Builder,
    min: Float64Builder,
    max: Float64Builder,
    scale: Int32Builder,
    zero_count: Int64Builder,
    zero_threshold: Float64Builder,
    positive_offset: Int32Builder,
    positive_bucket_counts: StringBuilder,
    negative_offset: Int32Builder,
    negative_bucket_counts: StringBuilder,
    service_name: StringBuilder,
    service_namespace: StringBuilder,
    service_instance_id: StringBuilder,
    resource_attributes: StringBuilder,
    scope_name: StringBuilder,
    scope_version: StringBuilder,
    scope_attributes: StringBuilder,
    metric_attributes: StringBuilder,
    flags: Int32Builder,
    exemplars_json: StringBuilder,
    aggregation_temporality: Int32Builder,
}

impl ExpHistogramBuilders {
    fn new() -> Self {
        Self {
            timestamp: timestamp_builder(),
            start_timestamp: timestamp_builder(),
            metric_name: StringBuilder::new(),
            metric_description: StringBuilder::new(),
            metric_unit: StringBuilder::new(),
            count: Int64Builder::new(),
            sum: Float64Builder::new(),
            min: Float64Builder::new(),
            max: Float64Builder::new(),
            scale: Int32Builder::new(),
            zero_count: Int64Builder::new(),
            zero_threshold: Float64Builder::new(),
            positive_offset: Int32Builder::new(),
            positive_bucket_counts: StringBuilder::new(),
            negative_offset: Int32Builder::new(),
            negative_bucket_counts: StringBuilder::new(),
            service_name: StringBuilder::new(),
            service_namespace: StringBuilder::new(),
            service_instance_id: StringBuilder::new(),
            resource_attributes: StringBuilder::new(),
            scope_name: StringBuilder::new(),
            scope_version: StringBuilder::new(),
            scope_attributes: StringBuilder::new(),
            metric_attributes: StringBuilder::new(),
            flags: Int32Builder::new(),
            exemplars_json: StringBuilder::new(),
            aggregation_temporality: Int32Builder::new(),
        }
    }

    fn append(
        &mut self,
        point: &ExponentialHistogramDataPointLazyView<'_>,
        ctx: &MetricContext<'_>,
        temporality: i32,
    ) -> Result<(), DecodeError> {
        let time = i64::try_from(point.time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: time_unix_nano {}",
                point.time_unix_nano
            ))
        })?;
        let start = i64::try_from(point.start_time_unix_nano).map_err(|_| {
            DecodeError::Unsupported(format!(
                "timestamp overflow: start_time_unix_nano {}",
                point.start_time_unix_nano
            ))
        })?;

        self.timestamp.append_value(nanos_to_micros(time));
        self.start_timestamp.append_value(nanos_to_micros(start));
        self.metric_name.append_value(ctx.name);
        self.metric_description.append_value(ctx.description);
        self.metric_unit.append_value(ctx.unit);
        self.count.append_value(point.count as i64);

        if let Some(s) = point.sum {
            self.sum.append_value(s);
        } else {
            self.sum.append_null();
        }
        if let Some(m) = point.min {
            self.min.append_value(m);
        } else {
            self.min.append_null();
        }
        if let Some(m) = point.max {
            self.max.append_value(m);
        } else {
            self.max.append_null();
        }

        self.scale.append_value(point.scale);
        self.zero_count.append_value(point.zero_count as i64);
        self.zero_threshold.append_value(point.zero_threshold);

        if let Some(pos) = point.positive.get()? {
            self.positive_offset.append_value(pos.offset);
            self.positive_bucket_counts.append_value(
                serde_json::to_string(&pos.bucket_counts[..]).unwrap_or_else(|_| "[]".into()),
            );
        } else {
            self.positive_offset.append_null();
            self.positive_bucket_counts.append_value("[]");
        }

        if let Some(neg) = point.negative.get()? {
            self.negative_offset.append_value(neg.offset);
            self.negative_bucket_counts.append_value(
                serde_json::to_string(&neg.bucket_counts[..]).unwrap_or_else(|_| "[]".into()),
            );
        } else {
            self.negative_offset.append_null();
            self.negative_bucket_counts.append_value("[]");
        }

        let origin = ctx.origin;
        self.service_name.append_value(&origin.service_name);
        self.service_namespace
            .append_option(origin.service_namespace.as_deref());
        self.service_instance_id
            .append_option(origin.service_instance_id.as_deref());
        self.resource_attributes
            .append_value(&origin.resource_attributes);
        self.scope_name.append_option(origin.scope_name.as_deref());
        self.scope_version
            .append_option(origin.scope_version.as_deref());
        self.scope_attributes.append_value(&origin.scope_attributes);
        self.metric_attributes
            .append_value(Attributes::decode(&point.attributes)?.to_json());
        self.flags.append_value(point.flags as i32);
        self.exemplars_json
            .append_value(exemplars_to_json(&point.exemplars)?);
        self.aggregation_temporality.append_value(temporality);

        Ok(())
    }

    fn finish(mut self) -> Result<Option<RecordBatch>, ArrowError> {
        let metric_name = self.metric_name.finish();
        if metric_name.len() == 0 {
            return Ok(None);
        }
        let schema = exp_histogram_schema();
        let arrays: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.start_timestamp.finish()),
            Arc::new(metric_name),
            Arc::new(self.metric_description.finish()),
            Arc::new(self.metric_unit.finish()),
            Arc::new(self.count.finish()),
            Arc::new(self.sum.finish()),
            Arc::new(self.min.finish()),
            Arc::new(self.max.finish()),
            Arc::new(self.scale.finish()),
            Arc::new(self.zero_count.finish()),
            Arc::new(self.zero_threshold.finish()),
            Arc::new(self.positive_offset.finish()),
            Arc::new(self.positive_bucket_counts.finish()),
            Arc::new(self.negative_offset.finish()),
            Arc::new(self.negative_bucket_counts.finish()),
            Arc::new(self.service_name.finish()),
            Arc::new(self.service_namespace.finish()),
            Arc::new(self.service_instance_id.finish()),
            Arc::new(self.resource_attributes.finish()),
            Arc::new(self.scope_name.finish()),
            Arc::new(self.scope_version.finish()),
            Arc::new(self.scope_attributes.finish()),
            Arc::new(self.metric_attributes.finish()),
            Arc::new(self.flags.finish()),
            Arc::new(self.exemplars_json.finish()),
            Arc::new(self.aggregation_temporality.finish()),
        ];
        Ok(Some(RecordBatch::try_new(Arc::new(schema), arrays)?))
    }
}

pub(crate) fn table_schema(table: crate::Table) -> Option<Schema> {
    use crate::Table;
    match table {
        Table::Spans => Some(traces_schema()),
        Table::Logs => Some(logs_schema()),
        Table::MetricsGauge => Some(gauge_schema()),
        Table::MetricsSum => Some(sum_schema()),
        Table::MetricsHistogram => Some(histogram_schema()),
        Table::MetricsExpHistogram => Some(exp_histogram_schema()),
        Table::Profiles => Some(crate::profiles::profile_schema().as_ref().clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_is_stored_only_if_its_type_accepts_it() {
        let accepts = |id: &[u8]| crate::SpanId::try_new(const_hex::encode(id)).is_ok();
        for id in [
            &[0u8; 8][..],
            &[0, 0, 0, 0, 0, 0, 0, 0xaf],
            &[1; 7],
            &[1; 16],
            &[],
        ] {
            let hex = hex_id::<8>("span_id", id);
            assert_eq!(hex.is_ok(), accepts(id), "{id:?}");
            if let Ok(hex) = hex {
                assert_eq!(hex.as_str(), const_hex::encode(id));
            }
        }
        assert!(
            optional_hex_id::<8>("parent_span_id", &[])
                .unwrap()
                .is_none()
        );
        assert_eq!(
            hex_id::<16>("trace_id", &[1; 8]).unwrap_err().to_string(),
            "parse error: invalid trace_id: expected 16 bytes, not all zero"
        );
    }
}
