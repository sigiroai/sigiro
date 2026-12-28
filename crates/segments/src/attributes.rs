//! OTLP attributes as JSON, borrowed from the request until they are written.
//!
//! Every signal stores attributes as JSON text, for each row, so this runs more often than
//! anything else in ingest.

use serde::ser::{Serialize, SerializeMap, Serializer};
use sigiro_otlp::buffa::{DecodeError, LazyRepeatedView};
use sigiro_otlp::common::v1::{AnyValueLazyView, KeyValueLazyView};
use sigiro_otlp::lazy_oneof::any_value::Value as Encoded;

/// An attribute value JSON can hold.
pub(crate) enum Value<'a> {
    Str(&'a str),
    Bool(bool),
    Int(i64),
    /// Finite: JSON has no NaN or infinity.
    Double(f64),
    Bytes(&'a [u8]),
    Array(Vec<Value<'a>>),
    Map(Attributes<'a>),
}

impl<'a> Value<'a> {
    /// `None` when there is no value, or JSON cannot hold it.
    #[inline]
    pub(crate) fn decode(value: &AnyValueLazyView<'a>) -> Result<Option<Self>, DecodeError> {
        let Some(value) = &value.value else {
            return Ok(None);
        };
        Ok(Some(match value {
            Encoded::StringValue(s) => Self::Str(s),
            Encoded::BoolValue(b) => Self::Bool(*b),
            Encoded::IntValue(i) => Self::Int(*i),
            Encoded::StringValueStrindex(i) => Self::Int(i64::from(*i)),
            Encoded::DoubleValue(d) if d.is_finite() => Self::Double(*d),
            Encoded::DoubleValue(_) => return Ok(None),
            Encoded::BytesValue(bytes) => Self::Bytes(bytes),
            Encoded::ArrayValue(array) => {
                let mut items = Vec::new();
                for item in &array.get_or_default()?.values {
                    items.extend(Self::decode(&item?)?);
                }
                Self::Array(items)
            }
            Encoded::KvlistValue(list) => {
                Self::Map(Attributes::decode(&list.get_or_default()?.values)?)
            }
        }))
    }
}

impl Serialize for Value<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Str(s) => serializer.serialize_str(s),
            Self::Bool(b) => serializer.serialize_bool(*b),
            Self::Int(i) => serializer.serialize_i64(*i),
            Self::Double(d) => serializer.serialize_f64(*d),
            Self::Bytes(bytes) => serializer.serialize_str(&const_hex::encode(bytes)),
            Self::Array(items) => serializer.collect_seq(items),
            Self::Map(attributes) => attributes.serialize(serializer),
        }
    }
}

/// The attributes JSON can hold, in the order sent.
#[inline]
pub(crate) fn decode_attributes<'a>(
    attributes: &LazyRepeatedView<'a, KeyValueLazyView<'a>>,
) -> Result<Vec<(&'a str, Value<'a>)>, DecodeError> {
    let mut members = Vec::with_capacity(attributes.len());
    for attribute in attributes {
        let attribute = attribute?;
        if let Some(value) = attribute.value.get()?
            && let Some(value) = Value::decode(&value)?
        {
            members.push((attribute.key, value));
        }
    }
    Ok(members)
}

/// Attributes as a JSON object: keys sorted, and the last of several equal keys kept.
pub(crate) struct Attributes<'a>(Vec<(&'a str, Value<'a>)>);

impl<'a> Attributes<'a> {
    pub(crate) fn new(mut members: Vec<(&'a str, Value<'a>)>) -> Self {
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

    pub(crate) fn decode(
        attributes: &LazyRepeatedView<'a, KeyValueLazyView<'a>>,
    ) -> Result<Self, DecodeError> {
        decode_attributes(attributes).map(Self::new)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn get(&self, key: &str) -> Option<&Value<'a>> {
        let at = self.0.binary_search_by_key(&key, |(key, _)| *key).ok()?;
        Some(&self.0[at].1)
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

#[cfg(test)]
mod tests {
    use super::*;
    use sigiro_otlp::buffa::{LazyMessageView, Message};
    use sigiro_otlp::common::v1::{
        AnyValue, ArrayValue, KeyValue, KeyValueList, KeyValueListLazyView,
    };
    use sigiro_otlp::oneof::any_value::Value as Sent;

    fn kv(key: &str, value: Option<Sent>) -> KeyValue {
        KeyValue {
            key: key.into(),
            value: value.map(|value| AnyValue { value: Some(value) }).into(),
            ..Default::default()
        }
    }

    fn json(values: Vec<KeyValue>) -> String {
        let bytes = KeyValueList { values }.encode_to_vec();
        let list = KeyValueListLazyView::decode_lazy(&bytes).unwrap();
        Attributes::decode(&list.values).unwrap().to_json()
    }

    #[test]
    fn keys_are_sorted_and_the_last_storable_duplicate_wins() {
        let attributes = vec![
            kv("b", Some(Sent::IntValue(1))),
            kv("a", Some(Sent::StringValue("quote \" and \n".into()))),
            kv("b", Some(Sent::IntValue(2))),
            kv("b", Some(Sent::DoubleValue(f64::NAN))),
            kv("none", None),
        ];
        assert_eq!(json(attributes), r#"{"a":"quote \" and \n","b":2}"#);
    }

    #[test]
    fn every_kind_of_value_becomes_json() {
        let any = |value| AnyValue { value: Some(value) };
        let map = KeyValueList {
            values: vec![
                kv("z", Some(Sent::BoolValue(true))),
                kv("a", Some(Sent::DoubleValue(f64::INFINITY))),
                kv("a", Some(Sent::DoubleValue(-0.0))),
            ],
        };
        let array = ArrayValue {
            values: vec![
                any(Sent::StringValue("é\u{1f}".into())),
                any(Sent::DoubleValue(f64::NAN)),
                AnyValue { value: None },
                any(map.clone().into()),
            ],
        };
        let attributes = vec![
            kv("array", Some(array.into())),
            kv("bytes", Some(Sent::BytesValue(vec![0, 255]))),
            kv("double", Some(Sent::DoubleValue(1e16))),
            kv("index", Some(Sent::StringValueStrindex(-3))),
            kv("int", Some(Sent::IntValue(i64::MIN))),
            kv("map", Some(map.into())),
        ];
        assert_eq!(
            json(attributes),
            r#"{"array":["é\u001f",{"a":-0.0,"z":true}],"bytes":"00ff","double":1e+16,"index":-3,"int":-9223372036854775808,"map":{"a":-0.0,"z":true}}"#
        );
    }
}
