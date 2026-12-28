//! Reading protobuf fields in place, without generated types.
//!
//! This accepts only bytes prost accepts. It may refuse more: callers fall back to prost, which
//! then decodes the message or explains what is wrong with it.

/// The message is malformed, or unusual enough to leave to prost.
#[derive(Debug, PartialEq)]
pub(crate) struct Refused;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Field<'a> {
    Varint(u64),
    Fixed64(u64),
    Bytes(&'a [u8]),
    Fixed32(u32),
}

/// The fields of one message, in order, each with its number. Stop at the first error.
pub(crate) struct Fields<'a>(pub(crate) &'a [u8]);

impl<'a> Iterator for Fields<'a> {
    type Item = Result<(u32, Field<'a>), Refused>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        (!self.0.is_empty()).then(|| self.field().ok_or(Refused))
    }
}

impl<'a> Fields<'a> {
    #[inline(always)]
    fn field(&mut self) -> Option<(u32, Field<'a>)> {
        let key = u32::try_from(self.varint()?).ok()?;
        let number = key >> 3;
        if number == 0 {
            return None;
        }
        let field = match key & 7 {
            0 => Field::Varint(self.varint()?),
            1 => Field::Fixed64(u64::from_le_bytes(self.array()?)),
            2 => {
                let len = usize::try_from(self.varint()?).ok()?;
                let (bytes, rest) = self.0.split_at_checked(len)?;
                self.0 = rest;
                Field::Bytes(bytes)
            }
            5 => Field::Fixed32(u32::from_le_bytes(self.array()?)),
            _ => return None,
        };
        Some((number, field))
    }

    #[inline]
    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (array, rest) = self.0.split_first_chunk()?;
        self.0 = rest;
        Some(*array)
    }

    /// At most ten bytes, the last of which holds only the 64th bit.
    #[inline]
    fn varint(&mut self) -> Option<u64> {
        if let [byte @ ..0x80, rest @ ..] = self.0 {
            self.0 = rest;
            return Some(u64::from(*byte));
        }
        self.long_varint()
    }

    fn long_varint(&mut self) -> Option<u64> {
        let mut value = 0;
        for i in 0..10 {
            let (&byte, rest) = self.0.split_first()?;
            self.0 = rest;
            value |= u64::from(byte & 0x7f) << (7 * i);
            if byte < 0x80 {
                return (i < 9 || byte < 2).then_some(value);
            }
        }
        None
    }
}

pub(crate) fn text(bytes: &[u8]) -> Result<&str, Refused> {
    simdutf8::basic::from_utf8(bytes).map_err(|_| Refused)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::encoding::{decode_varint, encode_varint};

    #[test]
    fn varints_match_prost() {
        let mut cases: Vec<Vec<u8>> = (0..64)
            .flat_map(|bit| [1u64 << bit, (1 << bit) - 1, !0 << bit])
            .map(|value| {
                let mut bytes = Vec::new();
                encode_varint(value, &mut bytes);
                bytes
            })
            .collect();
        for last in 0..4 {
            cases.push([&[0xff; 9][..], &[last]].concat());
            cases.push([&[0x80; 9][..], &[last]].concat());
        }
        cases.extend([vec![0x80, 0], vec![0x80], vec![0xff; 11], vec![]]);
        for bytes in cases {
            let mut fields = Fields(&bytes);
            let mut rest = &bytes[..];
            assert_eq!(fields.varint(), decode_varint(&mut rest).ok(), "{bytes:?}");
        }
    }

    #[test]
    fn a_length_past_the_end_and_a_group_are_refused() {
        for bytes in [
            &[0x0a, 2, b'x'][..],
            &[0x0b, 0x0c],
            &[0x02, 0],
            &[0x0d, 1, 2],
        ] {
            assert_eq!(Fields(bytes).next(), Some(Err(Refused)), "{bytes:?}");
        }
    }
}
