//! OTLP attributes as JSON, borrowed from the request until they are written.
//!
//! Every signal stores attributes as JSON text, for each row, so this runs more often than
//! anything else in ingest.

use sigiro_otlp::buffa::{DecodeError, LazyMessageFieldView, LazyRepeatedView, types};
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

    /// A field holding one scalar, as nearly all do, without building the generated views, which
    /// cost more than reading it. `None` leaves anything else, and anything wrong, to them.
    #[inline]
    pub(crate) fn scalar(field: &LazyMessageFieldView<'a, AnyValueLazyView<'a>>) -> Option<Self> {
        match field.fragments() {
            [value] => Self::scalar_in(value),
            _ => None,
        }
    }

    #[inline(always)]
    fn scalar_in(value: &'a [u8]) -> Option<Self> {
        let (tag, mut rest) = value.split_first()?;
        let value = match tag {
            0x0a => Self::Str(types::borrow_str(&mut rest).ok()?),
            0x10 => Self::Bool(types::decode_bool(&mut rest).ok()?),
            0x18 => Self::Int(types::decode_int64(&mut rest).ok()?),
            0x21 => match types::decode_double(&mut rest).ok()? {
                finite if finite.is_finite() => Self::Double(finite),
                _ => return None,
            },
            _ => return None,
        };
        rest.is_empty().then_some(value)
    }

    pub(crate) fn write_json(&self, out: &mut String) {
        match self {
            Self::Str(s) => write_text(s, out),
            Self::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Self::Int(i) => write_int(*i, out),
            Self::Double(d) => write_double(*d, out),
            Self::Bytes(bytes) => write_hex(bytes, out),
            Self::Array(items) => write_list(items, out, |item, out| item.write_json(out)),
            Self::Map(attributes) => attributes.write_json(out),
        }
    }
}

/// `items` as a JSON array, each written by `write`.
pub(crate) fn write_list<T>(
    items: impl IntoIterator<Item = T>,
    out: &mut String,
    write: impl Fn(T, &mut String),
) {
    out.push('[');
    for (index, item) in items.into_iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        write(item, out);
    }
    out.push(']');
}

pub(crate) fn write_int(value: impl itoa::Integer, out: &mut String) {
    out.push_str(itoa::Buffer::new().format(value));
}

/// `value` must be finite.
pub(crate) fn write_double(value: f64, out: &mut String) {
    out.push_str(zmij::Buffer::new().format_finite(value));
}

pub(crate) fn write_hex(bytes: &[u8], out: &mut String) {
    out.push('"');
    out.push_str(&const_hex::encode(bytes));
    out.push('"');
}

/// `text` as a JSON string, the same as `serde_json` writes it. Text is mostly plain, so this
/// copies whole plain runs.
pub(crate) fn write_text(text: &str, out: &mut String) {
    out.reserve(text.len() + text.len() / 8 + 2);
    out.push('"');
    let mut rest = text;
    loop {
        let (plain, tail) = rest.split_at(plain_prefix(rest.as_bytes()));
        out.push_str(plain);
        let Some(&escaped) = tail.as_bytes().first() else {
            break;
        };
        match escaped {
            b'"' => out.push_str("\\\""),
            b'\\' => out.push_str("\\\\"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            0x08 => out.push_str("\\b"),
            0x0c => out.push_str("\\f"),
            control => {
                out.push_str("\\u00");
                out.push_str(&const_hex::encode([control]));
            }
        }
        rest = &tail[1..];
    }
    out.push('"');
}

/// How many bytes come before the first one JSON must escape: a control character, `"` or `\`.
/// Tests eight bytes at a time; a byte's top bit ends up set in `found` when it must be escaped.
fn plain_prefix(text: &[u8]) -> usize {
    const ONES: u64 = u64::MAX / 0xff;
    const TOPS: u64 = ONES << 7;
    let below = |word: u64, limit: u8| word.wrapping_sub(ONES * u64::from(limit)) & !word;
    let (words, tail) = text.as_chunks::<8>();
    for (i, word) in words.iter().enumerate() {
        let word = u64::from_le_bytes(*word);
        let quote = below(word ^ (ONES * u64::from(b'"')), 1);
        let backslash = below(word ^ (ONES * u64::from(b'\\')), 1);
        let found = (below(word, 0x20) | quote | backslash) & TOPS;
        if found != 0 {
            return i * 8 + found.trailing_zeros() as usize / 8;
        }
    }
    let plain = |b: &u8| *b >= 0x20 && *b != b'"' && *b != b'\\';
    text.len() - tail.len() + tail.iter().take_while(|b| plain(b)).count()
}

/// The attributes JSON can hold, in the order sent.
#[inline]
pub(crate) fn decode_attributes<'a>(
    attributes: &LazyRepeatedView<'a, KeyValueLazyView<'a>>,
) -> Result<Vec<(&'a str, Value<'a>)>, DecodeError> {
    let mut members = Vec::with_capacity(attributes.len());
    for (index, &bytes) in attributes.raw_elements().iter().enumerate() {
        if let Some(member) = scalar_attribute(bytes) {
            members.push(member);
        } else if let Some(attribute) = attributes.try_get(index)?
            && let Some(value) = attribute.value.get()?
            && let Some(value) = Value::decode(&value)?
        {
            members.push((attribute.key, value));
        }
    }
    Ok(members)
}

/// A key and then a scalar, and nothing else; see [`Value::scalar`].
#[inline]
fn scalar_attribute(attribute: &[u8]) -> Option<(&str, Value<'_>)> {
    let mut rest = attribute.strip_prefix(&[0x0a])?;
    let key = types::borrow_str(&mut rest).ok()?;
    let mut rest = rest.strip_prefix(&[0x12])?;
    let value = types::borrow_bytes(&mut rest).ok()?;
    let value = Value::scalar_in(value)?;
    rest.is_empty().then_some((key, value))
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
        let mut out = String::with_capacity(256);
        self.write_json(&mut out);
        out
    }

    pub(crate) fn write_json(&self, out: &mut String) {
        out.push('{');
        for (index, (key, value)) in self.0.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            write_text(key, out);
            out.push(':');
            value.write_json(out);
        }
        out.push('}');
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

    /// Every byte value a string can hold, at every offset within a word and after every other
    /// kind of byte.
    #[test]
    fn text_matches_serde_json() {
        let json_text = |text: &str| {
            let mut out = String::new();
            write_text(text, &mut out);
            out
        };
        let chars = (0u8..0x80).map(char::from).chain(['é', '日', '😀']);
        for c in chars {
            for before in ["", "\"", "\\", "\u{1f}", " ", "é", "\u{7f}"] {
                for offset in 0..17 {
                    let text = format!("{}{before}{c}plain{c}", "x".repeat(offset));
                    assert_eq!(json_text(&text), serde_json::to_string(&text).unwrap());
                }
            }
        }
        assert_eq!(json_text(""), r#""""#);
    }

    /// The shortcut for scalars must agree with the generated views on every attribute, whole,
    /// cut short, damaged in any byte, or followed by another one's fields.
    #[test]
    fn scalars_read_the_same_as_the_generated_views() {
        let generated = |bytes: &[u8]| {
            let attribute = KeyValueLazyView::decode_lazy(bytes).ok()?;
            let value = attribute.value.get().ok()??;
            let value = Value::decode(&value).ok()??;
            let mut json = String::new();
            value.write_json(&mut json);
            Some((attribute.key.to_owned(), json))
        };
        let values = [
            Sent::StringValue(String::new()),
            Sent::StringValue("é plain".into()),
            Sent::StringValue("long ".repeat(60)),
            Sent::BoolValue(true),
            Sent::IntValue(-1),
            Sent::IntValue(300),
            Sent::DoubleValue(-0.5),
            Sent::DoubleValue(f64::NAN),
            Sent::BytesValue(vec![1]),
            Sent::StringValueStrindex(7),
        ];
        let sent: Vec<Vec<u8>> = values
            .into_iter()
            .flat_map(|value| [kv("", Some(value.clone())), kv("key", Some(value))])
            .map(|attribute| attribute.encode_to_vec())
            .collect();
        let mut cases = sent.clone();
        for bytes in &sent {
            cases.extend((0..bytes.len()).map(|len| bytes[..len].to_vec()));
            cases.extend(sent.iter().map(|next| [&bytes[..], next].concat()));
            for at in 0..bytes.len() {
                for flip in 1..=u8::MAX {
                    let mut damaged = bytes.clone();
                    damaged[at] ^= flip;
                    cases.push(damaged);
                }
            }
        }
        let mut taken = 0;
        for bytes in &cases {
            if let Some((key, value)) = scalar_attribute(bytes) {
                let mut json = String::new();
                value.write_json(&mut json);
                assert_eq!(generated(bytes), Some((key.to_owned(), json)), "{bytes:?}");
                taken += 1;
            }
        }
        assert!(
            taken > sent.len() / 2,
            "the shortcut took only {taken} cases"
        );
    }
}
