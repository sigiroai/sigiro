//! OTLP/JSON requests, turned into the protobuf that everything else reads.
//!
//! OTLP/JSON is protobuf's JSON except that trace and span IDs are hex, not base64. Hex digits are
//! base64 digits too, so parsing reads an ID's text as base64 without complaint; encoding it again
//! gives that text back, to be read as the hex it is.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use sigiro_otlp::buffa::Message;
use sigiro_otlp::collector::logs::v1::ExportLogsServiceRequest;
use sigiro_otlp::collector::metrics::v1::ExportMetricsServiceRequest;
use sigiro_otlp::collector::trace::v1::ExportTraceServiceRequest;
use sigiro_otlp::metrics::v1::Exemplar;
use sigiro_otlp::oneof::metric::Data;

use crate::DecodeError;

fn reread_as_hex(id: &mut Vec<u8>) -> Result<(), DecodeError> {
    let text = STANDARD.encode(&id);
    *id = const_hex::decode(&text)
        .map_err(|error| DecodeError::Parse(format!("invalid ID {text:?}: {error}")))?;
    Ok(())
}

pub(crate) fn traces(json: &[u8]) -> Result<Vec<u8>, DecodeError> {
    let mut request: ExportTraceServiceRequest = serde_json::from_slice(json)?;
    let scopes = request
        .resource_spans
        .iter_mut()
        .flat_map(|r| &mut r.scope_spans);
    for span in scopes.flat_map(|scope| &mut scope.spans) {
        reread_as_hex(&mut span.trace_id)?;
        reread_as_hex(&mut span.span_id)?;
        reread_as_hex(&mut span.parent_span_id)?;
        for link in &mut span.links {
            reread_as_hex(&mut link.trace_id)?;
            reread_as_hex(&mut link.span_id)?;
        }
    }
    Ok(request.encode_to_vec())
}

pub(crate) fn logs(json: &[u8]) -> Result<Vec<u8>, DecodeError> {
    let mut request: ExportLogsServiceRequest = serde_json::from_slice(json)?;
    let scopes = request
        .resource_logs
        .iter_mut()
        .flat_map(|r| &mut r.scope_logs);
    for log in scopes.flat_map(|scope| &mut scope.log_records) {
        reread_as_hex(&mut log.trace_id)?;
        reread_as_hex(&mut log.span_id)?;
    }
    Ok(request.encode_to_vec())
}

pub(crate) fn metrics(json: &[u8]) -> Result<Vec<u8>, DecodeError> {
    let mut request: ExportMetricsServiceRequest = serde_json::from_slice(json)?;
    let scopes = request
        .resource_metrics
        .iter_mut()
        .flat_map(|r| &mut r.scope_metrics);
    for metric in scopes.flat_map(|scope| &mut scope.metrics) {
        let exemplars: Vec<&mut Vec<Exemplar>> = match &mut metric.data {
            Some(Data::Gauge(d)) => d.data_points.iter_mut().map(|p| &mut p.exemplars).collect(),
            Some(Data::Sum(d)) => d.data_points.iter_mut().map(|p| &mut p.exemplars).collect(),
            Some(Data::Histogram(d)) => {
                d.data_points.iter_mut().map(|p| &mut p.exemplars).collect()
            }
            Some(Data::ExponentialHistogram(d)) => {
                d.data_points.iter_mut().map(|p| &mut p.exemplars).collect()
            }
            Some(Data::Summary(_)) => Vec::new(),
            None => {
                return Err(DecodeError::Parse(format!(
                    "metric {:?} is missing or has malformed metric data; expected exactly one of gauge, sum, histogram, exponentialHistogram, or summary",
                    metric.name
                )));
            }
        };
        for exemplar in exemplars.into_iter().flatten() {
            reread_as_hex(&mut exemplar.trace_id)?;
            reread_as_hex(&mut exemplar.span_id)?;
        }
    }
    Ok(request.encode_to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(trace_id: &str) -> serde_json::Value {
        serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": [{
            "traceId": trace_id,
            "spanId": "0123456789ABCDEF",
            "links": [{ "traceId": trace_id, "spanId": "0123456789abcdef" }],
        }] }] }] })
    }

    #[test]
    fn ids_are_hex_in_either_case() {
        let json = serde_json::to_vec(&span("00000000000000000000000000000fed")).unwrap();
        let request = traces(&json).unwrap();
        let request = ExportTraceServiceRequest::decode_from_slice(&request).unwrap();
        let span = &request.resource_spans[0].scope_spans[0].spans[0];
        assert_eq!(span.trace_id[13..], [0, 0x0f, 0xed]);
        assert_eq!(
            span.span_id,
            [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef]
        );
        assert_eq!(span.links[0].trace_id, span.trace_id);
        assert!(span.parent_span_id.is_empty());
    }

    #[test]
    fn an_id_that_is_not_hex_is_refused() {
        let json = serde_json::to_vec(&span("not hexadecimal but still base64")).unwrap();
        assert!(traces(&json).is_err());
        let json = serde_json::to_vec(&span("zz")).unwrap();
        assert!(traces(&json).is_err());
    }
}
