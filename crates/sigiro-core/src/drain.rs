//! DRAIN — log template extraction via fixed-depth tree clustering.
//!
//! Thin wrapper over the `drain3` crate. Masking of high-cardinality values
//! (UUIDs, IPs, hex, numbers) into placeholders happens before tokenization, so
//! identical-shaped logs collapse to a single template instead of spawning a
//! distinct cluster per value.
//!
//! Widely used for production log clustering. Reference:
//! "Drain: An Online Log Parsing Approach with Fixed Depth Tree" (2017).

use crate::log_mask::Masker;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

/// How much of a masked line its template covers, in bytes and in words. `drain3` refuses longer
/// lines, so the masked start of one is its template: lines that start alike group together. They
/// stay out of the tree, which never forgets a line and compares each new one to those it has;
/// prompts and responses would fill it.
const TEMPLATE_BYTES: usize = 1024;
const TEMPLATE_WORDS: usize = 64;

/// Masked lines remembered per word count.
const REMEMBERED_LINES: usize = 1024;

/// A DRAIN tree instance backed by `drain3::Matcher`.
pub struct DrainTree {
    masker: Masker,
    matcher: drain3::Matcher,
    /// By the number of words in the line, because `drain3` compares a line only to templates of
    /// its own length.
    lengths: Vec<Length>,
}

/// What is known about the lines of one length.
#[derive(Default)]
struct Length {
    /// The template of each masked line. Most lines are the same as an earlier one once masked,
    /// and get its template unless the tree has changed since.
    remembered: HashMap<String, Template>,
    /// Every template id seen. A new one means the tree added or generalized a template, which can
    /// change the best match of any line of this length.
    seen: HashSet<u64>,
}

#[derive(Clone)]
struct Template {
    text: std::sync::Arc<str>,
    id: u64,
    /// Bit `i` is set when word `i` varies.
    variables: u64,
}

/// A log line's template, and the line's own words where the template varies.
#[derive(Debug, PartialEq)]
pub struct Classified<'a> {
    pub template: std::sync::Arc<str>,
    pub id: u64,
    pub values: Vec<&'a str>,
}

impl Default for DrainTree {
    fn default() -> Self {
        Self::new()
    }
}

impl DrainTree {
    pub fn new() -> Self {
        let config = drain3::Config {
            max_bytes: TEMPLATE_BYTES,
            max_tokens: TEMPLATE_WORDS,
            ..Default::default()
        };
        Self {
            masker: Masker::new(),
            matcher: drain3::Matcher::new(config),
            lengths: (0..=TEMPLATE_WORDS).map(|_| Length::default()).collect(),
        }
    }

    /// High-cardinality values are masked into placeholders and `drain3`
    /// clusters the result. `values` holds the ORIGINAL space-delimited
    /// word at every variable position of the template — both masking
    /// placeholders (`<NUM>`, `<IP>`, `<UUID>`, `<HEX>`) and `drain3` `<*>`
    /// wildcards — in order. The template of a line longer than
    /// [`TEMPLATE_BYTES`] or [`TEMPLATE_WORDS`] covers its start.
    pub fn classify<'a>(&mut self, line: &'a str) -> Classified<'a> {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return Classified {
                template: "".into(),
                id: 0,
                values: Vec::new(),
            };
        }
        let line_start = start_of(trimmed, TEMPLATE_BYTES);
        let masked = self.masker.mask(line_start);
        let (start, words) = first_words(start_of(&masked, TEMPLATE_BYTES));
        let is_whole = start.len() == masked.len() && line_start.len() == trimmed.len();
        let template = match is_whole {
            true => self.template_of(start, words),
            false => Template::new(start.to_owned()),
        };
        let values = trimmed
            .split(' ')
            .take(TEMPLATE_WORDS)
            .enumerate()
            .filter(|(i, _)| template.variables >> i & 1 == 1)
            .map(|(_, word)| word)
            .collect();
        Classified {
            template: template.text,
            id: template.id,
            values,
        }
    }

    /// The template of a whole masked line of `words` words.
    fn template_of(&mut self, masked: &str, words: usize) -> Template {
        let length = &mut self.lengths[words];
        if let Some(template) = length.remembered.get(masked) {
            return template.clone();
        }
        let template = learn(&mut self.matcher, masked);
        if length.seen.insert(template.id) || length.remembered.len() >= REMEMBERED_LINES {
            length.remembered.clear();
        }
        length
            .remembered
            .insert(masked.to_owned(), template.clone());
        template
    }
}

/// Add a masked line to the tree and return the template it now has.
fn learn(matcher: &mut drain3::Matcher, masked: &str) -> Template {
    let text = match matcher.add_log_message(masked) {
        Ok(template) => render(&template),
        Err(error) => {
            tracing::debug!("drain3 training failed for line: {error}");
            masked.to_owned()
        }
    };
    Template::new(text)
}

impl Template {
    fn new(text: String) -> Self {
        let variables = text
            .split(' ')
            .take(TEMPLATE_WORDS)
            .enumerate()
            .filter(|(_, token)| is_variable(token))
            .fold(0, |bits, (i, _)| bits | 1 << i);
        Self {
            id: hash_template(&text),
            text: text.into(),
            variables,
        }
    }
}

/// `text`, or as many of its first words as fit in `limit` bytes, or as much of its first word.
fn start_of(text: &str, limit: usize) -> &str {
    if text.len() <= limit {
        return text;
    }
    let end = (0..=limit).rev().find(|at| text.is_char_boundary(*at));
    let start = &text[..end.unwrap_or(0)];
    let whole_words = match text[start.len()..].starts_with(char::is_whitespace) {
        true => Some(start.len()),
        false => start.rfind(char::is_whitespace),
    };
    start[..whole_words.unwrap_or(start.len())].trim_end()
}

/// At most the first [`TEMPLATE_WORDS`] words of `line`, and how many there are. Words are what
/// `drain3` takes them to be: whatever is between two spaces.
fn first_words(line: &str) -> (&str, usize) {
    let mut spaces = line.match_indices(' ');
    match spaces.nth(TEMPLATE_WORDS - 1) {
        Some((end, _)) => (&line[..end], TEMPLATE_WORDS),
        None => (line, line.matches(' ').count() + 1),
    }
}

fn render(template: &drain3::Template) -> String {
    let mut constants = template.tokens().iter();
    let mut text = String::new();
    for i in 0..template.token_count() {
        if i > 0 {
            text.push(' ');
        }
        let constant = if template.is_param(i) {
            None
        } else {
            constants.next()
        };
        text.push_str(constant.map_or("<*>", |token| token.as_ref()));
    }
    text
}

/// True if a template token is a variable position: a drain3 wildcard (`<*>`)
/// or a token carrying one of our masking placeholders.
fn is_variable(token: &str) -> bool {
    token.contains('<')
        && (token == "<*>"
            || token.contains("<NUM>")
            || token.contains("<IP>")
            || token.contains("<UUID>")
            || token.contains("<HEX>"))
}

/// Stable hash of a template string → u64 template_id.
fn hash_template(template: &str) -> u64 {
    let digest = Sha256::digest(template.as_bytes());
    u64::from_be_bytes(
        digest[..8]
            .try_into()
            .expect("SHA-256 digest has at least eight bytes"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Remembering lines must not change any result, in an order that keeps adding and
    /// generalizing templates while earlier lines repeat.
    #[test]
    fn remembered_lines_get_the_template_the_tree_would_give() {
        const VERBS: [&str; 6] = ["opened", "closed", "failed", "retried", "a b", "timed out"];
        let mut state = 7u64;
        let mut next = |n: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % n
        };
        let mut remembering = DrainTree::new();
        let mut plain = DrainTree::new();
        for i in 0..20_000 {
            let line = format!(
                "{} file {} by user{} {}",
                VERBS[next(1 + i / 4_000) as usize],
                next(50),
                ["A", "B", "C", "D"][next(1 + i / 6_000) as usize],
                ["ok", "x=1", "in 10.0.0.1"][next(3) as usize],
            );
            for length in &mut plain.lengths {
                length.remembered.clear();
            }
            assert_eq!(remembering.classify(&line), plain.classify(&line), "{line}");
        }
    }

    #[test]
    fn values_are_the_original_words_where_the_template_varies() {
        let mut tree = DrainTree::new();
        let line = "  request 42 from 10.0.0.1 took 1.5ms ";
        let classified = tree.classify(line);
        assert_eq!(
            &*classified.template,
            "request <NUM> from <IP> took <NUM>ms"
        );
        assert_eq!(classified.values, ["42", "10.0.0.1", "1.5ms"]);

        let spaced = tree.classify("level=info   took 15 ms\tin  10.0.0.1");
        assert_eq!(spaced.values, ["15", "10.0.0.1"]);
    }

    /// Long lines used to be their own template, whole, so they never grouped and were stored twice.
    #[test]
    fn long_lines_group_by_how_they_start() {
        let mut tree = DrainTree::new();
        let trace = |id: u32, tail: &str| {
            format!("panic in worker {id}: {} {}", "at frame ".repeat(200), tail)
        };
        let (first, second) = (trace(1, "abc"), trace(2, &"xyz ".repeat(5_000)));
        let first = tree.classify(&first);
        let second = tree.classify(&second);
        assert_eq!(first.id, second.id);
        assert_eq!((first.values, second.values), (vec!["1:"], vec!["2:"]));
        assert!(first.template.len() <= TEMPLATE_BYTES);

        let one_word = "é".repeat(5_000);
        assert!(tree.classify(&one_word).template.len() <= TEMPLATE_BYTES);
    }

    #[test]
    fn an_empty_line_has_no_template() {
        assert_eq!(DrainTree::new().classify(" \n").id, 0);
    }
}
