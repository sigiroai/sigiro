//! Replacing the parts of a log line that vary with placeholders.

use regex::Regex;
use std::borrow::Cow;

/// The rules, in order. Specific ones run before the number rule, so `10.0.0.1` becomes `<IP>` and
/// an id of 8 or more hex digits `<HEX>` before their digits are masked.
///
/// | Masks | Rule |
/// |---|---|
/// | `<UUID>` | `[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}` |
/// | `<IP>` | `\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b` |
/// | `<IP>` | `[0-9a-fA-F:]{3,}:[0-9a-fA-F:.]+` |
/// | `<HEX>` | `\b[0-9a-fA-F]{8,}\b` |
/// | `<NUM>` | `(^\|[^\w])(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)` |
///
/// This runs on every log line. Nearly all have a number and few have anything else, so the last
/// two rules are written out below, and [`Hints`] tells when the others cannot match.
pub(crate) struct Masker {
    uuid: Regex,
    ipv4: Regex,
    ipv6: Regex,
    hex: Regex,
    number: Regex,
    word: Regex,
}

/// What a line contains. A rule whose ingredients are missing cannot match. Placeholders never add
/// an ingredient, so this holds after earlier rules have run.
#[derive(Default)]
struct Hints {
    digit: bool,
    /// Eight hex digits in a row.
    hex_run: bool,
    dashes: usize,
    /// Dots between two digits.
    decimal_points: usize,
    /// A colon after three hex digits or colons, and before one more or a dot.
    ipv6_colon: bool,
}

impl Hints {
    fn of(line: &str) -> Self {
        let bytes = line.as_bytes();
        let is = |at: usize, test: fn(&u8) -> bool| bytes.get(at).is_some_and(test);
        let mut hints = Self::default();
        let (mut hex, mut hex_or_colon) = (0, 0);
        for (at, byte) in bytes.iter().enumerate() {
            match byte {
                b'-' => hints.dashes += 1,
                b'.' => {
                    let between =
                        at > 0 && is(at - 1, u8::is_ascii_digit) && is(at + 1, u8::is_ascii_digit);
                    hints.decimal_points += usize::from(between);
                }
                b':' if hex_or_colon >= 3 => {
                    hints.ipv6_colon |= is(at + 1, |b| {
                        b.is_ascii_hexdigit() || matches!(b, b':' | b'.')
                    });
                }
                _ => hints.digit |= byte.is_ascii_digit(),
            }
            let is_hex = byte.is_ascii_hexdigit();
            hex = if is_hex { hex + 1 } else { 0 };
            hex_or_colon = match is_hex || *byte == b':' {
                true => hex_or_colon + 1,
                false => 0,
            };
            hints.hex_run |= hex >= 8;
        }
        hints
    }
}

impl Masker {
    pub(crate) fn new() -> Self {
        let rule = |pattern| Regex::new(pattern).expect("a valid masking rule");
        Self {
            uuid: rule(
                r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
            ),
            ipv4: rule(r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b"),
            ipv6: rule(r"[0-9a-fA-F:]{3,}:[0-9a-fA-F:.]+"),
            hex: rule(r"\b[0-9a-fA-F]{8,}\b"),
            number: rule(r"(^|[^\w])(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)"),
            word: rule(r"^\w"),
        }
    }

    pub(crate) fn mask<'a>(&self, line: &'a str) -> Cow<'a, str> {
        if line.chars().any(|c| !c.is_ascii() && c.is_numeric()) {
            return self.mask_with_every_rule(line);
        }
        let hints = Hints::of(line);
        let mut masked = Cow::Borrowed(line);
        let rules = [
            (hints.hex_run && hints.dashes >= 4, &self.uuid, "<UUID>"),
            (hints.decimal_points >= 3, &self.ipv4, "<IP>"),
            (hints.ipv6_colon, &self.ipv6, "<IP>"),
        ];
        for (can_match, rule, placeholder) in rules {
            if can_match && let Cow::Owned(replaced) = rule.replace_all(&masked, placeholder) {
                masked = Cow::Owned(replaced);
            }
        }
        if hints.hex_run {
            masked = Cow::Owned(self.mask_at_word_starts(&masked, "<HEX>", |rest| {
                let digits = rest.bytes().take_while(u8::is_ascii_hexdigit).count();
                (digits >= 8 && !self.starts_with_word(&rest[digits..])).then_some(digits)
            }));
        }
        if hints.digit {
            masked = Cow::Owned(self.mask_at_word_starts(&masked, "<NUM>", number_len));
        }
        masked
    }

    /// Every rule as it is written, for text with digits that `\d` matches and the shortcuts do
    /// not know.
    fn mask_with_every_rule(&self, line: &str) -> Cow<'static, str> {
        let mut masked = line.to_owned();
        let rules = [
            (&self.uuid, "<UUID>"),
            (&self.ipv4, "<IP>"),
            (&self.ipv6, "<IP>"),
            (&self.hex, "<HEX>"),
            (&self.number, "${1}<NUM>"),
        ];
        for (rule, placeholder) in rules {
            if let Cow::Owned(replaced) = rule.replace_all(&masked, placeholder) {
                masked = replaced;
            }
        }
        Cow::Owned(masked)
    }

    /// Replace what `len` measures at the start of the line and after every character that is not
    /// part of a word. What follows a match is not such a place: the match itself ends in a word.
    fn mask_at_word_starts(
        &self,
        line: &str,
        placeholder: &str,
        len: impl Fn(&str) -> Option<usize>,
    ) -> String {
        let mut masked = String::with_capacity(line.len() + 16);
        let (mut copied, mut at) = (0, 0);
        let mut can_start = true;
        while at < line.len() {
            if can_start && let Some(len) = len(&line[at..]) {
                masked.push_str(&line[copied..at]);
                masked.push_str(placeholder);
                at += len;
                copied = at;
                can_start = false;
                continue;
            }
            let rest = &line[at..];
            can_start = !self.starts_with_word(rest);
            at += rest.chars().next().map_or(1, char::len_utf8);
        }
        masked.push_str(&line[copied..]);
        masked
    }

    fn starts_with_word(&self, text: &str) -> bool {
        match text.as_bytes().first() {
            None => false,
            Some(byte) if byte.is_ascii() => byte.is_ascii_alphanumeric() || *byte == b'_',
            Some(_) => self.word.is_match(text),
        }
    }
}

/// How long the number at the start of `text` is: `-?\d+(\.\d+)?([eE][+-]?\d+)?`.
fn number_len(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let digits = |from: usize| {
        let digits = bytes.get(from..)?.iter().take_while(|b| b.is_ascii_digit());
        let count = digits.count();
        (count > 0).then_some(from + count)
    };
    let mut end = digits(usize::from(bytes.first() == Some(&b'-')))?;
    if bytes.get(end) == Some(&b'.') {
        end = digits(end + 1).unwrap_or(end);
    }
    if matches!(bytes.get(end), Some(b'e' | b'E')) {
        let sign = usize::from(matches!(bytes.get(end + 1), Some(b'+' | b'-')));
        end = digits(end + 1 + sign).unwrap_or(end);
    }
    Some(end)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lines made of the pieces the rules look at, so that most are near a match.
    fn lines() -> impl Iterator<Item = String> {
        const PIECES: &[&str] = &[
            "1",
            "42",
            "007",
            "-",
            "--",
            ".",
            "..",
            ":",
            "::",
            " ",
            "  ",
            "e",
            "E",
            "+",
            "_",
            "a",
            "x",
            "F",
            "<",
            ">",
            "=",
            "/",
            "1.5",
            "1e9",
            "-3.2E-7",
            "10.0.0.1",
            "fe80::1",
            "12:30:45",
            "deadbeef",
            "cafebabe01",
            "123e4567-e89b-12d3-a456-426614174000",
            "é",
            "٣",
            "\t",
        ];
        let mut state = 1u64;
        let mut next = move |n: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as usize % n
        };
        (0..200_000).map(move |_| {
            let ascii_only = next(4) > 0;
            (0..1 + next(9))
                .map(|_| PIECES[next(PIECES.len())])
                .filter(|piece| !ascii_only || piece.is_ascii())
                .collect()
        })
    }

    #[test]
    fn the_shortcuts_mask_what_the_rules_mask() {
        let masker = Masker::new();
        let mut changed = 0;
        for line in lines() {
            let masked = masker.mask(&line);
            assert_eq!(masked, masker.mask_with_every_rule(&line), "{line:?}");
            changed += usize::from(masked != line);
        }
        assert!(
            changed > 100_000,
            "only {changed} lines had anything to mask"
        );
    }

    #[test]
    fn values_become_placeholders() {
        let masker = Masker::new();
        for (line, masked) in [
            ("took 15ms from 10.0.0.1", "took <NUM>ms from <IP>"),
            ("id=123e4567-e89b-12d3-a456-426614174000", "id=<UUID>"),
            ("commit deadbeef01 v1.2.3", "commit <HEX> v1.<NUM>"),
            ("nothing to mask", "nothing to mask"),
        ] {
            assert_eq!(masker.mask(line), masked);
        }
    }
}
