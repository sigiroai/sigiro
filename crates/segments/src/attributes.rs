//! OTLP attributes as JSON, serialized straight from the request.
//!
//! Every signal stores attributes as JSON text, for each row, so this runs more often than
//! anything else in ingest. Building a `serde_json::Value` first would copy every key and value.

use serde::ser::{Serialize, SerializeMap, Serializer};

use crate::otel_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};

/// Attributes as a JSON object: keys sorted, and the last of several equal keys kept.
pub(crate) struct Attributes<'a>(Vec<(&'a str, ValueRef<'a>)>);

impl<'a> Attributes<'a> {
    pub(crate) fn new(mut members: Vec<(&'a str, ValueRef<'a>)>) -> Self {
        members.sort_by_key(|(key, _)| *key);
        members.dedup_by(|later, kept| {
            let same = later.0 == kept.0;
            if same {
                std::mem::swap(later, kept);
            }
            same
        });
        Self(members)
    }

    pub(crate) fn of(attributes: &'a [KeyValue]) -> Self {
        Self::new(storable(attributes).collect())
    }

    pub(crate) fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "{}".to_string())
    }
}

impl Serialize for Attributes<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in &self.0 {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

/// The attributes JSON can hold, in the order sent.
pub(crate) fn storable(attributes: &[KeyValue]) -> impl Iterator<Item = (&str, ValueRef<'_>)> {
    attributes
        .iter()
        .filter_map(|kv| Some((kv.key.as_str(), ValueRef::new(kv.value.as_ref()?)?)))
}

/// An attribute value JSON can hold, borrowed from wherever it was decoded.
pub(crate) enum ValueRef<'a> {
    Str(&'a str),
    Bool(bool),
    Int(i64),
    /// Finite; see [`ValueRef::double`].
    Double(f64),
    Bytes(&'a [u8]),
    /// An array or a map.
    Nested(&'a AnyValue),
    /// An array or a map decoded for this value; see [`ValueRef::nested`].
    Owned(Box<AnyValue>),
}

impl<'a> ValueRef<'a> {
    pub(crate) fn new(value: &'a AnyValue) -> Option<Self> {
        Some(match value.value.as_ref()? {
            Value::StringValue(s) => Self::Str(s),
            Value::StringValueStrindex(i) => Self::Int(i64::from(*i)),
            Value::BoolValue(b) => Self::Bool(*b),
            Value::IntValue(i) => Self::Int(*i),
            Value::DoubleValue(d) => return Self::double(*d),
            Value::BytesValue(bytes) => Self::Bytes(bytes),
            Value::ArrayValue(_) | Value::KvlistValue(_) => Self::Nested(value),
        })
    }

    /// `None` for NaN and infinity, which JSON does not have.
    pub(crate) fn double(value: f64) -> Option<Self> {
        value.is_finite().then_some(Self::Double(value))
    }

    /// `None` unless the value is an array or a map.
    pub(crate) fn nested(value: AnyValue) -> Option<Self> {
        matches!(
            value.value,
            Some(Value::ArrayValue(_) | Value::KvlistValue(_))
        )
        .then(|| Self::Owned(Box::new(value)))
    }
}

impl Serialize for ValueRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Str(s) => serializer.serialize_str(s),
            Self::Bool(b) => serializer.serialize_bool(*b),
            Self::Int(i) => serializer.serialize_i64(*i),
            Self::Double(d) => serializer.serialize_f64(*d),
            Self::Bytes(bytes) => serializer.serialize_str(&const_hex::encode(bytes)),
            Self::Nested(value) => serialize_nested(value, serializer),
            Self::Owned(value) => serialize_nested(value, serializer),
        }
    }
}

fn serialize_nested<S: Serializer>(value: &AnyValue, serializer: S) -> Result<S::Ok, S::Error> {
    match &value.value {
        Some(Value::ArrayValue(array)) => {
            serializer.collect_seq(array.values.iter().filter_map(ValueRef::new))
        }
        Some(Value::KvlistValue(list)) => Attributes::of(&list.values).serialize(serializer),
        _ => serializer.serialize_unit(),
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
            Attributes::of(&attributes).to_json(),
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
                serde_json::to_string(&ValueRef::new(&value)).unwrap(),
                any_value_to_json(&value).unwrap().to_string()
            );
        }
    }
}
