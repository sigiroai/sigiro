//! `gen DIR`, `time WHICH FILE PASSES`, `dump WHICH FILE`, where WHICH is `today`, `fast`, `logs` or `metrics`. See ../README.md.

mod corpus;
mod fast;
mod wire;

use std::io::Write;
use std::time::Instant;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, Float64Type, Int32Type, Int64Type, TimestampMicrosecondType};
use arrow::record_batch::RecordBatch;
use sigiro_segments::{InputFormat, transform_logs, transform_metrics, transform_traces_split};

#[cfg(not(feature = "musl-malloc"))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["gen", dir] => generate(dir),
        ["time", which, file, passes] => time(which, file, passes.parse().expect("PASSES")),
        ["dump", which, file] => dump(which, file),
        _ => {
            eprintln!("usage: gen DIR | time WHICH FILE PASSES | dump WHICH FILE");
            std::process::exit(2);
        }
    }
}

fn generate(dir: &str) {
    let mut r = corpus::Rng::new(1);
    let sets = [
        ("web", corpus::web(&mut r)),
        ("genai", corpus::genai(&mut r)),
        ("odd", corpus::odd(&mut r, 200_000)),
        ("logs", corpus::logs(&mut r, 64, 512, false)),
        ("metrics", corpus::metrics(&mut r, 64, 512, false)),
        ("odd-logs", corpus::logs(&mut r, 4000, 8, true)),
        ("odd-metrics", corpus::metrics(&mut r, 4000, 24, true)),
    ];
    for (name, requests) in sets {
        let mut out = Vec::new();
        for request in &requests {
            out.extend((request.len() as u32).to_le_bytes());
            out.extend(request);
        }
        std::fs::write(format!("{dir}/{name}.bin"), &out).expect("write corpus");
        println!("{name}: {} requests, {} bytes", requests.len(), out.len());
    }
}

fn split(file: &[u8]) -> Vec<&[u8]> {
    let (mut rest, mut out) = (file, Vec::new());
    while let Some((len, tail)) = rest.split_first_chunk::<4>() {
        let (request, tail) = tail.split_at(u32::from_le_bytes(*len) as usize);
        out.push(request);
        rest = tail;
    }
    out
}

/// The batches of an accepted request, and how many of its records were changed or skipped.
type Output = Option<(Vec<RecordBatch>, u64)>;

fn transformer(which: &str) -> impl FnMut(&[u8]) -> Output {
    let empty = transform_traces_split(&[], InputFormat::Protobuf).expect("an empty request");
    let schemas = (empty.spans.schema(), empty.values.schema());
    let mut scratch = fast::Scratch::default();
    let which = which.to_owned();
    move |request| match which.as_str() {
        "fast" => {
            let t = fast::transform(request, &mut scratch, &schemas).ok()?;
            Some((vec![t.spans, t.values], t.clamped_spans as u64))
        }
        "today" => {
            let t = transform_traces_split(request, InputFormat::Protobuf).ok()?;
            Some((vec![t.spans, t.values], t.clamped_spans as u64))
        }
        "logs" => {
            let (batch, rejected) = transform_logs(request, InputFormat::Protobuf).ok()?;
            Some((vec![batch], rejected))
        }
        "metrics" => {
            let m = transform_metrics(request, InputFormat::Protobuf).ok()?;
            let skipped = m.skipped.total() as u64;
            let batches = [m.gauge, m.sum, m.histogram, m.exp_histogram];
            Some((batches.into_iter().flatten().collect(), skipped))
        }
        _ => panic!("today, fast, logs or metrics"),
    }
}

/// Print nanoseconds per pass over the whole file, one line each.
fn time(which: &str, file: &str, passes: usize) {
    let data = std::fs::read(file).expect("read corpus");
    let requests = split(&data);
    let mut transform = transformer(which);
    for _ in 0..passes {
        let start = Instant::now();
        for request in &requests {
            std::hint::black_box(transform(request));
        }
        println!("{}", start.elapsed().as_nanos());
    }
}

/// Print every cell, so two implementations can be compared with `cmp`.
fn dump(which: &str, file: &str) {
    let data = std::fs::read(file).expect("read corpus");
    let mut transform = transformer(which);
    let mut out = std::io::BufWriter::new(std::io::stdout().lock());
    for request in split(&data) {
        match transform(request) {
            None => out.write_all(b"refused\n").expect("write"),
            Some((batches, changed)) => {
                writeln!(out, "ok {changed}").expect("write");
                for batch in &batches {
                    dump_batch(&mut out, batch);
                }
            }
        }
    }
}

fn dump_batch(out: &mut impl Write, batch: &RecordBatch) {
    writeln!(out, "rows {}", batch.num_rows()).expect("write");
    for column in batch.columns() {
        for row in 0..batch.num_rows() {
            if column.is_null(row) {
                out.write_all(b"null\n").expect("write");
                continue;
            }
            match column.data_type() {
                DataType::Utf8 => {
                    let text = column.as_string::<i32>().value(row);
                    writeln!(out, "{}:{text}", text.len())
                }
                DataType::Int32 => {
                    writeln!(out, "{}", column.as_primitive::<Int32Type>().value(row))
                }
                DataType::Int64 => {
                    writeln!(out, "{}", column.as_primitive::<Int64Type>().value(row))
                }
                DataType::Float64 => {
                    writeln!(out, "{}", column.as_primitive::<Float64Type>().value(row))
                }
                DataType::Boolean => writeln!(out, "{}", column.as_boolean().value(row)),
                DataType::Timestamp(..) => {
                    let column = column.as_primitive::<TimestampMicrosecondType>();
                    writeln!(out, "{}", column.value(row))
                }
                other => panic!("unexpected column type {other}"),
            }
            .expect("write");
        }
    }
}
