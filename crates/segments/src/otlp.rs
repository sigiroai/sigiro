use std::sync::Arc;

use arrow::array::{
    Array, Float64Builder, Int32Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use serde_json::Value as JsonValue;

use crate::attributes::Attributes;
use crate::logs::{LogRef, decode_log};
use crate::otel_proto::tonic::{
    common::v1::{InstrumentationScope, KeyValue},
    resource::v1::Resource,
};
use crate::request::decode_request;
use crate::span_values::SpanValueBuilders;
use crate::spans::{SpanRef, decode_span};
use crate::wire::Refused;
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
    Protobuf(#[from] prost::DecodeError),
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
    fn new(resource: Option<&Resource>, scope: Option<&InstrumentationScope>) -> Self {
        Self {
            service_name: service_name_or_unknown(resource),
            service_namespace: extract_string_attr(resource, "service.namespace"),
            service_instance_id: extract_string_attr(resource, "service.instance.id"),
            resource_attributes: attrs_to_json(resource.map_or(&[], |r| &r.attributes)),
            scope_name: scope.map(|s| s.name.clone()),
            scope_version: scope.map(|s| s.version.clone()),
            scope_attributes: attrs_to_json(scope.map_or(&[], |s| &s.attributes)),
        }
    }
}

pub struct TraceBuilders {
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

    fn append_span(&mut self, span: SpanRef<'_>, origin: &Origin) -> Result<(), DecodeError> {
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
        self.span_kind.append_value(span.kind);

        self.status_code.append_value(span.status_code);
        if span.status_message.is_empty() {
            self.status_message.append_null();
        } else {
            self.status_message.append_value(span.status_message);
        }

        self.resource_attributes
            .append_value(&origin.resource_attributes);
        self.scope_name.append_option(origin.scope_name.as_deref());
        self.scope_version
            .append_option(origin.scope_version.as_deref());
        self.scope_attributes.append_value(&origin.scope_attributes);
        match &mut self.values {
            None => self
                .span_attributes
                .append_value(Attributes::new(span.attributes).to_json()),
            Some(values) => {
                let (inline, refs) = values
                    .split(span.attributes, nanos_to_micros(start))
                    .map_err(DecodeError::Json)?;
                self.span_attributes.append_value(inline);
                self.span_attribute_refs.append_option(refs);
            }
        }

        self.events_json.append_value(events_to_json(&span.events));
        self.links_json.append_value(links_to_json(&span.links));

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
    use prost::Message;

    let (builders, rejected) = match format {
        InputFormat::Protobuf => match append_logs_in_place(bytes) {
            Ok(appended) => appended,
            Err(Refused) => append_logs(Message::decode(bytes)?),
        },
        InputFormat::Json => append_logs(serde_json::from_slice(bytes)?),
    };
    Ok((builders.finish()?, rejected))
}

pub fn transform_metrics(bytes: &[u8], format: InputFormat) -> Result<MetricBatches, DecodeError> {
    match format {
        InputFormat::Protobuf => decode_metrics_protobuf(bytes),
        InputFormat::Json => decode_metrics_json(bytes),
    }
}

fn decode_traces(
    bytes: &[u8],
    format: InputFormat,
    split_values: bool,
) -> Result<TraceBuilders, DecodeError> {
    use prost::Message;

    let request = match format {
        InputFormat::Protobuf => match append_in_place(TraceBuilders::new(split_values), bytes) {
            Ok(builders) => return Ok(builders),
            Err(Refused) => Message::decode(bytes)?,
        },
        InputFormat::Json => serde_json::from_slice(bytes)?,
    };
    append_request(TraceBuilders::new(split_values), request)
}

/// Append every span without decoding the request into its own structs first. When this refuses a
/// request, [`append_request`] decides whether to accept it and says what is wrong if not.
fn append_in_place(mut builders: TraceBuilders, request: &[u8]) -> Result<TraceBuilders, Refused> {
    for resource in decode_request(request)? {
        for scope in resource.scopes {
            let origin = Origin::new(resource.resource.as_ref(), scope.scope.as_ref());
            for span in scope.records {
                builders
                    .append_span(decode_span(span)?, &origin)
                    .map_err(|_| Refused)?;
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

fn append_request(
    mut builders: TraceBuilders,
    request: crate::otel_proto::tonic::collector::trace::v1::ExportTraceServiceRequest,
) -> Result<TraceBuilders, DecodeError> {
    for resource_spans in request.resource_spans {
        let resource = resource_spans.resource.as_ref();
        for scope_spans in resource_spans.scope_spans {
            let origin = Origin::new(resource, scope_spans.scope.as_ref());
            for span in scope_spans.spans {
                builders.append_span(SpanRef::from(&span), &origin)?;
            }
        }
    }
    Ok(builders)
}

/// The logs counterpart of [`append_in_place`], with the number of records that were skipped.
fn append_logs_in_place(request: &[u8]) -> Result<(LogBuilders, u64), Refused> {
    let mut builders = LogBuilders::new();
    let mut rejected = 0;
    for resource in decode_request(request)? {
        for scope in resource.scopes {
            let origin = Origin::new(resource.resource.as_ref(), scope.scope.as_ref());
            for log in scope.records {
                rejected += builders.append_or_skip(decode_log(log)?, &origin);
            }
        }
    }
    Ok((builders, rejected))
}

fn append_logs(
    request: crate::otel_proto::tonic::collector::logs::v1::ExportLogsServiceRequest,
) -> (LogBuilders, u64) {
    let mut builders = LogBuilders::new();
    let mut rejected: u64 = 0;

    for resource_logs in request.resource_logs {
        let resource = resource_logs.resource.as_ref();
        for scope_logs in resource_logs.scope_logs {
            let origin = Origin::new(resource, scope_logs.scope.as_ref());
            for log in scope_logs.log_records {
                rejected += builders.append_or_skip(LogRef::from(&log), &origin);
            }
        }
    }
    (builders, rejected)
}

fn decode_metrics_protobuf(bytes: &[u8]) -> Result<MetricBatches, DecodeError> {
    use crate::otel_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use prost::Message;

    let request = ExportMetricsServiceRequest::decode(bytes)?;
    decode_metrics_request(request, false)
}

fn decode_metrics_json(bytes: &[u8]) -> Result<MetricBatches, DecodeError> {
    use crate::otel_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;

    let request: ExportMetricsServiceRequest = serde_json::from_slice(bytes)?;
    decode_metrics_request(request, true)
}

fn decode_metrics_request(
    request: crate::otel_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest,
    reject_missing_data: bool,
) -> Result<MetricBatches, DecodeError> {
    use crate::otel_proto::tonic::metrics::v1::metric::Data;

    let mut gauge = GaugeBuilders::new();
    let mut sum = SumBuilders::new();
    let mut histogram = HistogramBuilders::new();
    let mut exp_histogram = ExpHistogramBuilders::new();
    let mut skipped = SkippedMetrics::default();

    for resource_metrics in request.resource_metrics {
        let resource = resource_metrics.resource.as_ref();
        for scope_metrics in resource_metrics.scope_metrics {
            let origin = Origin::new(resource, scope_metrics.scope.as_ref());
            for metric in scope_metrics.metrics {
                let ctx = MetricContext {
                    name: &metric.name,
                    description: &metric.description,
                    unit: &metric.unit,
                    origin: &origin,
                };

                match metric.data {
                    Some(Data::Gauge(g)) => {
                        for point in g.data_points {
                            if !gauge.append(&point, &ctx)? {
                                track_skipped_value(&point.value, &mut skipped);
                            }
                        }
                    }
                    Some(Data::Sum(s)) => {
                        let temporality = s.aggregation_temporality;
                        let monotonic = s.is_monotonic;
                        for point in s.data_points {
                            if !sum.append(&point, &ctx, temporality, monotonic)? {
                                track_skipped_value(&point.value, &mut skipped);
                            }
                        }
                    }
                    Some(Data::Histogram(h)) => {
                        let temporality = h.aggregation_temporality;
                        for point in h.data_points {
                            histogram.append(&point, &ctx, temporality)?;
                        }
                    }
                    Some(Data::ExponentialHistogram(eh)) => {
                        let temporality = eh.aggregation_temporality;
                        for point in eh.data_points {
                            exp_histogram.append(&point, &ctx, temporality)?;
                        }
                    }
                    Some(Data::Summary(s)) => {
                        skipped.summaries += s.data_points.len();
                    }
                    None if reject_missing_data => {
                        return Err(DecodeError::Parse(format!(
                            "metric {:?} is missing or has malformed metric data; expected exactly one of gauge, sum, histogram, exponentialHistogram, or summary",
                            metric.name
                        )));
                    }
                    None => {}
                }
            }
        }
    }

    Ok(MetricBatches {
        gauge: gauge
            .finish()
            .map_err(|e| DecodeError::Parse(e.to_string()))?,
        sum: sum
            .finish()
            .map_err(|e| DecodeError::Parse(e.to_string()))?,
        histogram: histogram
            .finish()
            .map_err(|e| DecodeError::Parse(e.to_string()))?,
        exp_histogram: exp_histogram
            .finish()
            .map_err(|e| DecodeError::Parse(e.to_string()))?,
        skipped,
    })
}

fn track_skipped_value(
    value: &Option<crate::otel_proto::tonic::metrics::v1::number_data_point::Value>,
    skipped: &mut SkippedMetrics,
) {
    match value {
        Some(crate::otel_proto::tonic::metrics::v1::number_data_point::Value::AsDouble(d))
            if d.is_nan() =>
        {
            skipped.nan_values += 1
        }
        Some(crate::otel_proto::tonic::metrics::v1::number_data_point::Value::AsDouble(d))
            if d.is_infinite() =>
        {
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
pub(crate) const UNKNOWN_SERVICE: &str = "unknown_service";

/// The resource's `service.name`, the same for every signal. A placeholder
/// such as `unknown_service:python3` is kept as sent because it names the
/// process; a missing or empty name becomes [`UNKNOWN_SERVICE`]. Telemetry is
/// never dropped for its service name, and no row has an empty one.
fn service_name_or_unknown(
    resource: Option<&crate::otel_proto::tonic::resource::v1::Resource>,
) -> String {
    extract_string_attr(resource, "service.name")
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| UNKNOWN_SERVICE.to_owned())
}

fn extract_string_attr(
    resource: Option<&crate::otel_proto::tonic::resource::v1::Resource>,
    key: &str,
) -> Option<String> {
    resource.and_then(|r| {
        r.attributes.iter().find_map(|kv| {
            if kv.key == key {
                kv.value.as_ref().and_then(|v| match &v.value {
                    Some(crate::otel_proto::tonic::common::v1::any_value::Value::StringValue(
                        s,
                    )) if !s.is_empty() => Some(s.clone()),
                    _ => None,
                })
            } else {
                None
            }
        })
    })
}

pub(crate) fn attrs_to_json(attrs: &[KeyValue]) -> String {
    Attributes::of(attrs).to_json()
}

pub(crate) fn any_value_to_json(
    av: &crate::otel_proto::tonic::common::v1::AnyValue,
) -> Option<JsonValue> {
    use crate::otel_proto::tonic::common::v1::any_value::Value;
    match &av.value {
        Some(Value::StringValue(s)) => Some(JsonValue::String(s.clone())),
        Some(Value::StringValueStrindex(i)) => Some(JsonValue::Number((*i).into())),
        Some(Value::BoolValue(b)) => Some(JsonValue::Bool(*b)),
        Some(Value::IntValue(i)) => Some(JsonValue::Number((*i).into())),
        Some(Value::DoubleValue(d)) => serde_json::Number::from_f64(*d).map(JsonValue::Number),
        Some(Value::ArrayValue(arr)) => {
            let values: Vec<JsonValue> = arr.values.iter().filter_map(any_value_to_json).collect();
            Some(JsonValue::Array(values))
        }
        Some(Value::KvlistValue(kvlist)) => {
            let mut map = serde_json::Map::new();
            for kv in &kvlist.values {
                if let Some(val) = &kv.value
                    && let Some(json_val) = any_value_to_json(val)
                {
                    map.insert(kv.key.clone(), json_val);
                }
            }
            Some(JsonValue::Object(map))
        }
        Some(Value::BytesValue(bytes)) => Some(JsonValue::String(const_hex::encode(bytes))),
        None => None,
    }
}

fn events_to_json(events: &[crate::otel_proto::tonic::trace::v1::span::Event]) -> String {
    if events.is_empty() {
        return "[]".to_string();
    }
    #[derive(serde::Serialize)]
    struct Event<'a> {
        attributes: Attributes<'a>,
        name: &'a str,
        time_unix_nano: u64,
    }
    let arr: Vec<Event<'_>> = events
        .iter()
        .map(|e| Event {
            attributes: Attributes::of(&e.attributes),
            name: &e.name,
            time_unix_nano: e.time_unix_nano,
        })
        .collect();
    serde_json::to_string(&arr).unwrap_or_else(|_| "[]".to_string())
}

fn links_to_json(links: &[crate::otel_proto::tonic::trace::v1::span::Link]) -> String {
    if links.is_empty() {
        return "[]".to_string();
    }
    #[derive(serde::Serialize)]
    struct Link<'a> {
        attributes: Attributes<'a>,
        span_id: String,
        trace_id: String,
        trace_state: &'a str,
    }
    let arr: Vec<Link<'_>> = links
        .iter()
        .map(|l| Link {
            attributes: Attributes::of(&l.attributes),
            span_id: const_hex::encode(&l.span_id),
            trace_id: const_hex::encode(&l.trace_id),
            trace_state: &l.trace_state,
        })
        .collect();
    serde_json::to_string(&arr).unwrap_or_else(|_| "[]".to_string())
}

fn exemplars_to_json(exemplars: &[crate::otel_proto::tonic::metrics::v1::Exemplar]) -> String {
    if exemplars.is_empty() {
        return "[]".to_string();
    }
    use crate::otel_proto::tonic::metrics::v1::exemplar::Value;

    #[derive(serde::Serialize)]
    struct Exemplar<'a> {
        filtered_attributes: Attributes<'a>,
        span_id: String,
        time_unix_nano: u64,
        trace_id: String,
        value: Option<Number>,
    }
    #[derive(serde::Serialize)]
    #[serde(untagged)]
    enum Number {
        Int(i64),
        Double(f64),
    }
    let arr: Vec<Exemplar<'_>> = exemplars
        .iter()
        .map(|e| Exemplar {
            filtered_attributes: Attributes::of(&e.filtered_attributes),
            span_id: const_hex::encode(&e.span_id),
            time_unix_nano: e.time_unix_nano,
            trace_id: const_hex::encode(&e.trace_id),
            value: e.value.as_ref().map(|value| match value {
                Value::AsInt(i) => Number::Int(*i),
                Value::AsDouble(d) if d.is_finite() => Number::Double(*d),
                Value::AsDouble(_) => Number::Int(0),
            }),
        })
        .collect();
    serde_json::to_string(&arr).unwrap_or_else(|_| "[]".to_string())
}

pub struct LogBuilders {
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

    /// Append a log record, or skip an unusable one. Returns how many were skipped.
    fn append_or_skip(&mut self, log: LogRef<'_>, origin: &Origin) -> u64 {
        match self.append_log(log, origin) {
            Ok(()) => 0,
            Err(e) => {
                tracing::debug!("skipping unusable log record: {e}");
                1
            }
        }
    }

    fn append_log(&mut self, log: LogRef<'_>, origin: &Origin) -> Result<(), DecodeError> {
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

        self.severity_number.append_value(log.severity_number);
        self.severity_text.append_value(log.severity_text);
        self.body.append_value(&log.body);

        self.resource_attributes
            .append_value(&origin.resource_attributes);
        self.scope_name.append_option(origin.scope_name.as_deref());
        self.scope_version
            .append_option(origin.scope_version.as_deref());
        self.scope_attributes.append_value(&origin.scope_attributes);
        self.log_attributes
            .append_value(Attributes::new(log.attributes).to_json());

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
        point: &crate::otel_proto::tonic::metrics::v1::NumberDataPoint,
        ctx: &MetricContext<'_>,
    ) -> Result<bool, DecodeError> {
        let val = match &point.value {
            Some(crate::otel_proto::tonic::metrics::v1::number_data_point::Value::AsInt(i)) => {
                *i as f64
            }
            Some(crate::otel_proto::tonic::metrics::v1::number_data_point::Value::AsDouble(d)) => {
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
            .append_value(attrs_to_json(&point.attributes));
        self.flags.append_value(point.flags as i32);
        self.exemplars_json
            .append_value(exemplars_to_json(&point.exemplars));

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
        point: &crate::otel_proto::tonic::metrics::v1::NumberDataPoint,
        ctx: &MetricContext<'_>,
        temporality: i32,
        monotonic: bool,
    ) -> Result<bool, DecodeError> {
        let val = match &point.value {
            Some(crate::otel_proto::tonic::metrics::v1::number_data_point::Value::AsInt(i)) => {
                *i as f64
            }
            Some(crate::otel_proto::tonic::metrics::v1::number_data_point::Value::AsDouble(d)) => {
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
            .append_value(attrs_to_json(&point.attributes));
        self.flags.append_value(point.flags as i32);
        self.exemplars_json
            .append_value(exemplars_to_json(&point.exemplars));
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
        point: &crate::otel_proto::tonic::metrics::v1::HistogramDataPoint,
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
            serde_json::to_string(&point.bucket_counts).unwrap_or_else(|_| "[]".into()),
        );
        self.explicit_bounds.append_value(
            serde_json::to_string(&point.explicit_bounds).unwrap_or_else(|_| "[]".into()),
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
            .append_value(attrs_to_json(&point.attributes));
        self.flags.append_value(point.flags as i32);
        self.exemplars_json
            .append_value(exemplars_to_json(&point.exemplars));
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
        point: &crate::otel_proto::tonic::metrics::v1::ExponentialHistogramDataPoint,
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

        if let Some(pos) = &point.positive {
            self.positive_offset.append_value(pos.offset);
            self.positive_bucket_counts.append_value(
                serde_json::to_string(&pos.bucket_counts).unwrap_or_else(|_| "[]".into()),
            );
        } else {
            self.positive_offset.append_null();
            self.positive_bucket_counts.append_value("[]");
        }

        if let Some(neg) = &point.negative {
            self.negative_offset.append_value(neg.offset);
            self.negative_bucket_counts.append_value(
                serde_json::to_string(&neg.bucket_counts).unwrap_or_else(|_| "[]".into()),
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
            .append_value(attrs_to_json(&point.attributes));
        self.flags.append_value(point.flags as i32);
        self.exemplars_json
            .append_value(exemplars_to_json(&point.exemplars));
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
    use crate::otel_proto::tonic::common::v1::{AnyValue, any_value::Value};
    use crate::otel_proto::tonic::trace::v1::span::Event;

    /// A request with every span field, every kind of value, and unsorted and repeated keys.
    fn full_request() -> Vec<u8> {
        use crate::otel_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
        use crate::otel_proto::tonic::common::v1::{ArrayValue, KeyValueList};
        use crate::otel_proto::tonic::trace::v1::{
            ResourceSpans, ScopeSpans, Span, Status, span::Link,
        };
        use prost::Message;

        let any = |value| AnyValue { value: Some(value) };
        let kv = |key: &str, value| KeyValue {
            key: key.into(),
            value: Some(any(value)),
            ..Default::default()
        };
        let text = |s: &str| Value::StringValue(s.into());
        let list = KeyValueList {
            values: vec![kv("y", text("é")), kv("x", Value::IntValue(-1))],
        };
        let array = ArrayValue {
            values: vec![any(text("a")), any(Value::KvlistValue(list.clone()))],
        };
        let attributes = vec![
            kv("s", text("q\"\n")),
            kv("b", Value::BoolValue(true)),
            kv("i", Value::IntValue(300)),
            kv("d", Value::DoubleValue(0.1)),
            kv("nan", Value::DoubleValue(f64::NAN)),
            kv("bytes", Value::BytesValue(vec![1, 255])),
            kv("array", Value::ArrayValue(array)),
            kv("map", Value::KvlistValue(list)),
            kv("index", Value::StringValueStrindex(-2)),
            KeyValue {
                key: "none".into(),
                key_strindex: 3,
                ..Default::default()
            },
            kv("s", text("last")),
        ];
        let span = Span {
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            parent_span_id: vec![3; 8],
            trace_state: "k=v".into(),
            name: "op".into(),
            kind: 2,
            start_time_unix_nano: 5_000,
            end_time_unix_nano: 9_000,
            dropped_attributes_count: 200,
            events: vec![Event {
                time_unix_nano: 6_000,
                name: "e".into(),
                attributes: attributes[..2].to_vec(),
                ..Default::default()
            }],
            dropped_events_count: 2,
            links: vec![Link {
                trace_id: vec![4; 16],
                span_id: vec![5; 8],
                attributes: attributes[2..3].to_vec(),
                ..Default::default()
            }],
            dropped_links_count: 3,
            status: Some(Status {
                message: "bad".into(),
                code: 2,
            }),
            flags: 257,
            attributes: attributes.clone(),
        };
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![kv("service.name", text("web"))],
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: "lib".into(),
                        version: "1".into(),
                        ..Default::default()
                    }),
                    spans: vec![span],
                    schema_url: "u".into(),
                }],
                schema_url: "u".into(),
            }],
        }
        .encode_to_vec()
    }

    /// Every log field, twice over: a string body and a structured one.
    fn full_log_request() -> Vec<u8> {
        use crate::otel_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
        use crate::otel_proto::tonic::common::v1::KeyValueList;
        use crate::otel_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
        use prost::Message;

        let kv = |key: &str, value| KeyValue {
            key: key.into(),
            value: Some(AnyValue { value: Some(value) }),
            ..Default::default()
        };
        let map = Value::KvlistValue(KeyValueList {
            values: vec![kv("y", Value::BoolValue(true)), kv("x", Value::IntValue(1))],
        });
        let log = |body| LogRecord {
            time_unix_nano: 7_000,
            observed_time_unix_nano: 9_000,
            severity_number: 9,
            severity_text: "INFO".into(),
            body: Some(AnyValue { value: Some(body) }),
            attributes: vec![kv("b", map.clone()), kv("a", Value::DoubleValue(0.5))],
            dropped_attributes_count: 1,
            flags: 1,
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            event_name: "event".into(),
        };
        let log_records = vec![log(Value::StringValue("é \"q\"".into())), log(map.clone())];
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records,
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec()
    }

    fn logs_in_place(bytes: &[u8]) -> Option<(RecordBatch, u64)> {
        let (builders, rejected) = append_logs_in_place(bytes).ok()?;
        Some((builders.finish().unwrap(), rejected))
    }

    fn logs_by_prost(bytes: &[u8]) -> Option<(RecordBatch, u64)> {
        let (builders, rejected) = append_logs(prost::Message::decode(bytes).ok()?);
        Some((builders.finish().unwrap(), rejected))
    }

    /// The request cut at every byte, and with every bit flipped.
    fn damaged(request: &[u8]) -> impl Iterator<Item = Vec<u8>> {
        let cut = (0..request.len()).map(|len| request[..len].to_vec());
        let flipped = (0..request.len() * 8).map(|bit| {
            let mut request = request.to_vec();
            request[bit / 8] ^= 1 << (bit % 8);
            request
        });
        cut.chain(flipped)
    }

    #[test]
    fn a_damaged_log_request_is_never_decoded_differently_in_place() {
        let request = full_log_request();
        assert_eq!(logs_in_place(&request).unwrap().0.num_rows(), 2);
        assert_eq!(logs_in_place(&request), logs_by_prost(&request));
        let mut accepted = 0;
        for damaged in damaged(&request) {
            if let Some(logs) = logs_in_place(&damaged) {
                accepted += 1;
                assert_eq!(Some(logs), logs_by_prost(&damaged), "{damaged:?}");
            }
        }
        assert!(accepted > request.len(), "{accepted}");
    }

    #[test]
    fn exemplars_are_json_with_sorted_keys() {
        use crate::otel_proto::tonic::metrics::v1::{Exemplar, exemplar};

        let exemplar = |value| Exemplar {
            filtered_attributes: vec![],
            time_unix_nano: 5,
            span_id: vec![1; 8],
            trace_id: vec![2; 16],
            value,
        };
        let json = exemplars_to_json(&[
            exemplar(Some(exemplar::Value::AsDouble(0.5))),
            exemplar(Some(exemplar::Value::AsInt(-1))),
            exemplar(Some(exemplar::Value::AsDouble(f64::NAN))),
            exemplar(None),
        ]);
        let expected = ["0.5", "-1", "0", "null"].map(|value| {
            format!(
                r#"{{"filtered_attributes":{{}},"span_id":"{}","time_unix_nano":5,"trace_id":"{}","value":{value}}}"#,
                "01".repeat(8),
                "02".repeat(16)
            )
        });
        assert_eq!(json, format!("[{}]", expected.join(",")));
    }

    type Batches = (RecordBatch, Option<RecordBatch>);

    fn in_place(bytes: &[u8]) -> Option<Batches> {
        let builders = append_in_place(TraceBuilders::new(true), bytes).ok()?;
        Some(builders.finish_with_values().unwrap())
    }

    fn by_prost(bytes: &[u8]) -> Option<Batches> {
        let request = prost::Message::decode(bytes).ok()?;
        let builders = append_request(TraceBuilders::new(true), request).ok()?;
        Some(builders.finish_with_values().unwrap())
    }

    #[test]
    fn a_full_request_is_decoded_in_place_as_prost_decodes_it() {
        let request = full_request();
        assert!(in_place(&request).is_some());
        assert_eq!(in_place(&request), by_prost(&request));
    }

    /// Whatever decoding in place accepts, prost accepts too, with the same result.
    #[test]
    fn a_damaged_request_is_never_decoded_differently_in_place() {
        let request = full_request();
        let mut accepted = 0;
        for damaged in damaged(&request) {
            if let Some(batches) = in_place(&damaged) {
                accepted += 1;
                assert_eq!(Some(batches), by_prost(&damaged), "{damaged:?}");
            }
        }
        assert!(accepted > request.len(), "{accepted}");
    }

    /// A `ResourceSpans` that names its resource twice: prost merges the two.
    #[test]
    fn a_request_left_to_prost_still_decodes() {
        let request = full_request();
        let twice = [0x0a, 4, 0x0a, 0, 0x0a, 0];
        let merged = [&request[..], &twice].concat();
        assert_eq!(in_place(&merged), None);
        assert_eq!(
            transform_traces(&merged, InputFormat::Protobuf).unwrap(),
            transform_traces(&request, InputFormat::Protobuf).unwrap()
        );
    }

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

    /// `serde_json` parses this number one digit off, so it must not be read back from text.
    #[test]
    fn event_attributes_keep_floats_exactly() {
        let event = Event {
            time_unix_nano: u64::MAX,
            name: "e".into(),
            attributes: vec![KeyValue {
                key: "k".into(),
                value: Some(AnyValue {
                    value: Some(Value::DoubleValue(0.10000023841857911)),
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            events_to_json(&[event]),
            r#"[{"attributes":{"k":0.10000023841857911},"name":"e","time_unix_nano":18446744073709551615}]"#
        );
    }
}
