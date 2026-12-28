//! A borrowing protobuf cursor that accepts and rejects the same bytes as prost.

/// The payload is not a valid OTLP request, or sigiro refuses it.
#[derive(Debug)]
pub struct Bad;

/// Messages may nest this deep, as in prost.
pub const MAX_DEPTH: u32 = 100;

pub fn enter(depth: u32) -> Result<u32, Bad> {
    depth.checked_sub(1).ok_or(Bad)
}

#[derive(Clone, Copy)]
pub struct Cursor<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, at: 0 }
    }

    /// The next field's number and wire type, or `None` at the end.
    #[inline]
    pub fn field(&mut self) -> Result<Option<(u32, u8)>, Bad> {
        if self.at == self.data.len() {
            return Ok(None);
        }
        let key = u32::try_from(self.varint()?).map_err(|_| Bad)?;
        if key < 8 {
            return Err(Bad);
        }
        Ok(Some((key >> 3, (key & 7) as u8)))
    }

    #[inline]
    pub fn varint(&mut self) -> Result<u64, Bad> {
        let first = *self.data.get(self.at).ok_or(Bad)?;
        self.at += 1;
        if first < 0x80 {
            return Ok(u64::from(first));
        }
        let mut value = u64::from(first & 0x7f);
        for i in 1..10 {
            let byte = *self.data.get(self.at).ok_or(Bad)?;
            self.at += 1;
            value |= u64::from(byte & 0x7f) << (7 * i);
            if byte < 0x80 {
                return if i == 9 && byte > 1 {
                    Err(Bad)
                } else {
                    Ok(value)
                };
            }
        }
        Err(Bad)
    }

    #[inline]
    pub fn fixed<const N: usize>(&mut self) -> Result<[u8; N], Bad> {
        let bytes = self.data[self.at..].first_chunk::<N>().ok_or(Bad)?;
        self.at += N;
        Ok(*bytes)
    }

    #[inline]
    pub fn bytes(&mut self) -> Result<&'a [u8], Bad> {
        let len = usize::try_from(self.varint()?).map_err(|_| Bad)?;
        let rest = &self.data[self.at..];
        let bytes = rest.get(..len).ok_or(Bad)?;
        self.at += len;
        Ok(bytes)
    }

    #[inline]
    pub fn str(&mut self) -> Result<&'a str, Bad> {
        std::str::from_utf8(self.bytes()?).map_err(|_| Bad)
    }

    /// Skip a field this schema does not know.
    pub fn skip(&mut self, number: u32, wire: u8, depth: u32) -> Result<(), Bad> {
        match wire {
            0 => self.varint().map(drop),
            1 => self.fixed::<8>().map(drop),
            2 => self.bytes().map(drop),
            3 => {
                let depth = enter(depth)?;
                loop {
                    match self.field()?.ok_or(Bad)? {
                        (n, 4) => return if n == number { Ok(()) } else { Err(Bad) },
                        (n, w) => self.skip(n, w, depth)?,
                    }
                }
            }
            5 => self.fixed::<4>().map(drop),
            _ => Err(Bad),
        }
    }
}
