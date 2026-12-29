//! Requests recorded from another protobuf implementation (prost 0.14), and the rows sigiro stored
//! for them before it read protobuf with buffa. `tests/recorded/NAME.binpb` sets every field and
//! every kind of value, with attributes unsorted and repeated; `NAME.txt` lists every cell.

use std::fmt::Write;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, Float64Type, Int32Type, Int64Type, TimestampMicrosecondType};
use arrow::record_batch::RecordBatch;
use sigiro_segments::{
    DecodeError, InputFormat, transform_logs, transform_metrics, transform_otlp_profiles,
    transform_traces_split,
};

fn cell(column: &dyn Array, row: usize) -> String {
    if column.is_null(row) {
        return "null".into();
    }
    match column.data_type() {
        DataType::Utf8 => format!("{:?}", column.as_string::<i32>().value(row)),
        DataType::Utf8View => format!("{:?}", column.as_string_view().value(row)),
        DataType::Int32 => column.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => column.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Float64 => column.as_primitive::<Float64Type>().value(row).to_string(),
        DataType::Boolean => column.as_boolean().value(row).to_string(),
        DataType::Timestamp(..) => {
            let column = column.as_primitive::<TimestampMicrosecondType>();
            column.value(row).to_string()
        }
        DataType::List(_) => {
            let items = column.as_list::<i32>().value(row);
            let items: Vec<_> = (0..items.len()).map(|i| cell(&items, i)).collect();
            items.join(" ")
        }
        other => panic!("unexpected column type {other}"),
    }
}

fn cells(batches: &[RecordBatch]) -> String {
    let mut out = String::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            writeln!(out, "row {row}").unwrap();
            for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
                writeln!(out, "  {}: {}", field.name(), cell(column, row)).unwrap();
            }
        }
    }
    out
}

fn traces(request: &[u8]) -> Result<Vec<RecordBatch>, DecodeError> {
    let traces = transform_traces_split(request, InputFormat::Protobuf)?;
    Ok(vec![traces.spans, traces.values])
}

fn logs(request: &[u8]) -> Result<Vec<RecordBatch>, DecodeError> {
    let (logs, _rejected) = transform_logs(request, InputFormat::Protobuf)?;
    Ok(vec![logs])
}

fn metrics(request: &[u8]) -> Result<Vec<RecordBatch>, DecodeError> {
    let m = transform_metrics(request, InputFormat::Protobuf)?;
    let batches = [m.gauge, m.sum, m.histogram, m.exp_histogram];
    Ok(batches.into_iter().flatten().collect())
}

fn profiles(request: &[u8]) -> Result<Vec<RecordBatch>, DecodeError> {
    Ok(vec![transform_otlp_profiles(request)?])
}

type Transform = fn(&[u8]) -> Result<Vec<RecordBatch>, DecodeError>;

const RECORDED: [(&str, Transform, &[u8], &str); 4] = [
    (
        "traces",
        traces,
        include_bytes!("recorded/traces.binpb"),
        include_str!("recorded/traces.txt"),
    ),
    (
        "logs",
        logs,
        include_bytes!("recorded/logs.binpb"),
        include_str!("recorded/logs.txt"),
    ),
    (
        "metrics",
        metrics,
        include_bytes!("recorded/metrics.binpb"),
        include_str!("recorded/metrics.txt"),
    ),
    (
        "profiles",
        profiles,
        include_bytes!("recorded/profiles.binpb"),
        include_str!("recorded/profiles.txt"),
    ),
];

#[test]
fn recorded_requests_store_the_same_rows() {
    for (name, transform, request, rows) in RECORDED {
        assert_eq!(cells(&transform(request).unwrap()), rows, "{name}");
    }
}

/// Cut each request at every byte and flip a bit of every byte: it is stored or refused, never a panic.
#[test]
fn damaged_requests_do_not_panic() {
    for (_, transform, request, _) in RECORDED {
        let mut refused = 0;
        for len in 0..request.len() {
            refused += usize::from(transform(&request[..len]).is_err());
        }
        for bit in (0..request.len()).map(|byte| byte * 8 + byte % 8) {
            let mut request = request.to_vec();
            request[bit / 8] ^= 1 << (bit % 8);
            refused += usize::from(transform(&request).is_err());
        }
        assert!(refused > request.len());
    }
}
