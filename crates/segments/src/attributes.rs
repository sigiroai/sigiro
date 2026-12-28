//! OTLP attributes as JSON, serialized straight from the request.
//!
//! Every signal stores attributes as JSON text, for each row, so this runs more often than
//! anything else in ingest. Building a `serde_json::Value` first would copy every key and value.

use serde::ser::{Serialize, SerializeMap, Serializer};

use crate::otel_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};

/// Attributes as a JSON object: keys sorted, the last of several equal keys kept, and attributes
/// JSON cannot hold (no value, NaN, infinity) left out.
pub(crate) struct Attributes<'a>(Vec<&'a KeyValue>);

impl<'a> Attributes<'a> {
    pub(crate) fn new(attributes: impl IntoIterator<Item = &'a KeyValue>) -> Self {
        let mut members: Vec<&KeyValue> = attributes
            .into_iter()
            .filter(|kv| kv.value.as_ref().is_some_and(has_json))
            .collect();
        members.sort_by(|a, b| a.key.cmp(&b.key));
        members.dedup_by(|later, kept| {
            let same = later.key == kept.key;
            if same {
                *kept = later;
            }
            same
        });
        Self(members)
    }

    pub(crate) fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "{}".to_string())
    }
}

impl Serialize for Attributes<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for kv in &self.0 {
            map.serialize_entry(&kv.key, &kv.value.as_ref().map(Json))?;
        }
        map.end()
    }
}

/// Whether JSON can hold the value.
pub(crate) fn has_json(value: &AnyValue) -> bool {
    match &value.value {
        None => false,
        Some(Value::DoubleValue(d)) => d.is_finite(),
        Some(_) => true,
    }
}

/// One attribute value as JSON; null when [`has_json`] is false.
pub(crate) struct Json<'a>(pub(crate) &'a AnyValue);

impl Serialize for Json<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.0.value {
            None => serializer.serialize_unit(),
            Some(Value::StringValue(s)) => serializer.serialize_str(s),
            Some(Value::StringValueStrindex(i)) => serializer.serialize_i32(*i),
            Some(Value::BoolValue(b)) => serializer.serialize_bool(*b),
            Some(Value::IntValue(i)) => serializer.serialize_i64(*i),
            Some(Value::DoubleValue(d)) => serializer.serialize_f64(*d),
            Some(Value::ArrayValue(array)) => {
                serializer.collect_seq(array.values.iter().filter(|v| has_json(v)).map(Json))
            }
            Some(Value::KvlistValue(list)) => Attributes::new(&list.values).serialize(serializer),
            Some(Value::BytesValue(bytes)) => serializer.serialize_str(&const_hex::encode(bytes)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::otel_proto::tonic::common::v1::{ArrayValue, KeyValueList};
    use crate::otlp::any_value_to_json;

    fn any(value: Value) -> AnyValue {
        AnyValue { value: Some(value) }
    }

    fn kv(key: &str, value: Option<Value>) -> KeyValue {
        KeyValue {
            key: key.into(),
            value: value.map(any),
            ..Default::default()
        }
    }

    #[test]
    fn keys_are_sorted_and_the_last_storable_duplicate_wins() {
        let attributes = [
            kv("b", Some(Value::IntValue(1))),
            kv("a", Some(Value::StringValue("quote \" and \n".into()))),
            kv("b", Some(Value::IntValue(2))),
            kv("b", Some(Value::DoubleValue(f64::NAN))),
            kv("none", None),
        ];
        assert_eq!(
            Attributes::new(&attributes).to_json(),
            r#"{"a":"quote \" and \n","b":2}"#
        );
    }

    /// The text must match what going through `serde_json::Value` gives, for every kind of value.
    #[test]
    fn every_kind_of_value_matches_its_json_tree() {
        let values = [
            Value::StringValue("é\u{1f}".into()),
            Value::StringValueStrindex(-3),
            Value::BoolValue(true),
            Value::IntValue(i64::MIN),
            Value::DoubleValue(1e16),
            Value::DoubleValue(-0.0),
            Value::BytesValue(vec![0, 255]),
        ];
        let list = Value::KvlistValue(KeyValueList {
            values: vec![
                kv("z", Some(values[0].clone())),
                kv("a", Some(Value::DoubleValue(f64::INFINITY))),
                kv("a", Some(values[5].clone())),
            ],
        });
        let array = Value::ArrayValue(ArrayValue {
            values: values
                .iter()
                .cloned()
                .chain([list.clone(), Value::DoubleValue(f64::NAN)])
                .map(any)
                .chain([AnyValue { value: None }])
                .collect(),
        });
        for value in values.into_iter().chain([list, array]).map(any) {
            assert_eq!(
                serde_json::to_string(&Json(&value)).unwrap(),
                any_value_to_json(&value).unwrap().to_string()
            );
        }
    }
}
