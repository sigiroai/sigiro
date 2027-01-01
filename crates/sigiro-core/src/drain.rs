//! Log templates: what log lines of the same shape have in common.
//!
//! `drain3` does the work, as [Drain3](https://github.com/logpai/Drain3) does: it replaces the
//! parts that [`masking`] describes with placeholders, then groups similar lines in a tree.

use drain3::{Change, ClusterId, Config, Drain, MaskingInstruction};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// How much of a line its template covers. The start of a long line, such as a stack trace, is
/// what tells it from others; most of the rest of it is text no other line shares, which would be
/// stored a second time as the template.
const TEMPLATE_BYTES: usize = 1024;

/// Templates kept, after which the one unused for longest is dropped. A new line is compared with
/// every template of its length that starts the same, so lines that never repeat, such as prompts,
/// would make each later one slower without end.
const MAX_TEMPLATES: NonZeroUsize = NonZeroUsize::new(1000).expect("not zero");

/// Specific rules run before the number rule, so `10.0.0.1` becomes `<IP>` and an id of 8 or more
/// hex digits `<HEX>` before their digits are masked. They look at ASCII only and capture nothing:
/// either makes the regexes several times slower, and this runs on every line.
fn masking() -> Vec<MaskingInstruction> {
    [
        (
            r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
            "<UUID>",
        ),
        (
            r"(?-u:\b)[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}(?-u:\b)",
            "<IP>",
        ),
        (r"[0-9a-fA-F:]{3,}:[0-9a-fA-F:.]+", "<IP>"),
        (r"(?-u:\b)[0-9a-fA-F]{8,}(?-u:\b)", "<HEX>"),
        (r"(?-u:\b)[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?", "<NUM>"),
    ]
    .map(|(pattern, mask)| MaskingInstruction::new(pattern, mask))
    .into()
}

pub struct DrainTree {
    drain: Drain,
    /// How each template is stored, until the tree changes it.
    templates: HashMap<ClusterId, Template>,
}

#[derive(Clone)]
struct Template {
    text: Arc<str>,
    id: u64,
    /// The words that vary.
    variables: Arc<[usize]>,
}

/// A log line's template, and the line's own words where the template varies.
#[derive(Debug, PartialEq)]
pub struct Classified<'a> {
    pub template: Arc<str>,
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
        let config = Config {
            masking: masking(),
            max_clusters: Some(MAX_TEMPLATES),
            ..Config::default()
        };
        Self {
            drain: Drain::new(config).expect("the masking rules are valid"),
            templates: HashMap::new(),
        }
    }

    /// Add a line to the tree and return its template as it is now. The template of a line longer
    /// than [`TEMPLATE_BYTES`] covers its start.
    pub fn classify<'a>(&mut self, line: &'a str) -> Classified<'a> {
        let start = start_of(line.trim(), TEMPLATE_BYTES);
        if start.is_empty() {
            return Classified {
                template: "".into(),
                id: 0,
                values: Vec::new(),
            };
        }
        let trained = self.drain.train(start);
        if trained.change != Change::Unchanged {
            self.templates.remove(&trained.cluster_id);
        }
        if self.templates.len() > 2 * MAX_TEMPLATES.get() {
            let drain = &self.drain;
            self.templates.retain(|id, _| drain.cluster(*id).is_some());
        }
        let drain = &self.drain;
        let template = self.templates.entry(trained.cluster_id).or_insert_with(|| {
            let cluster = drain.cluster(trained.cluster_id);
            Template::new(cluster.expect("a line's own template is kept").template())
        });
        let words: Vec<&str> = start.split_whitespace().collect();
        Classified {
            template: Arc::clone(&template.text),
            id: template.id,
            values: template
                .variables
                .iter()
                .filter_map(|i| words.get(*i).copied())
                .collect(),
        }
    }
}

impl Template {
    fn new(text: &str) -> Self {
        let variables = text
            .split(' ')
            .enumerate()
            .filter(|(_, word)| is_variable(word))
            .map(|(i, _)| i)
            .collect();
        Self {
            id: hash_template(text),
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

/// Whether a template's word varies: `drain3` found it to, or [`masking`] replaced part of it.
fn is_variable(word: &str) -> bool {
    ["<*>", "<NUM>", "<IP>", "<UUID>", "<HEX>"]
        .iter()
        .any(|placeholder| word.contains(placeholder))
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

    #[test]
    fn values_are_the_original_words_where_the_template_varies() {
        let mut tree = DrainTree::new();
        let line = "  request 42 from 10.0.0.1  took 1.5ms at\t-3 ";
        let classified = tree.classify(line);
        assert_eq!(
            &*classified.template,
            "request <NUM> from <IP> took <NUM>ms at -<NUM>"
        );
        assert_eq!(classified.values, ["42", "10.0.0.1", "1.5ms", "-3"]);
    }

    #[test]
    fn specific_placeholders_win_over_numbers() {
        let mut tree = DrainTree::new();
        for (line, template) in [
            ("id=123e4567-e89b-12d3-a456-426614174000", "id=<UUID>"),
            ("commit deadbeef01 v1.2.3", "commit <HEX> v1.<NUM>"),
            ("listening on fe80::1:9090", "listening on <IP>"),
            ("第5章 café 2026-12-29", "第<NUM>章 café <NUM>-<NUM>-<NUM>"),
        ] {
            assert_eq!(&*tree.classify(line).template, template);
        }
    }

    #[test]
    fn a_word_that_differs_becomes_a_wildcard_and_the_template_gets_a_new_id() {
        let mut tree = DrainTree::new();
        let before = tree.classify("connection to alice closed early").id;
        let after = tree.classify("connection to bob closed early");
        assert_eq!(&*after.template, "connection to <*> closed early");
        assert_eq!(after.values, ["bob"]);
        assert_ne!(after.id, before);
        let again = tree.classify("connection to alice closed early");
        assert_eq!(again.values, ["alice"]);
    }

    /// Long lines used to be their own template, whole, so they never grouped and were stored twice.
    #[test]
    fn long_lines_group_by_how_they_start() {
        let mut tree = DrainTree::new();
        let trace = |id: u32, tail: &str| {
            format!("panic in worker {id}: {} {tail}", "at frame ".repeat(200))
        };
        let (first, second) = (trace(1, "abc"), trace(2, &"xyz ".repeat(5_000)));
        let first = tree.classify(&first);
        let second = tree.classify(&second);
        assert_eq!(first.id, second.id);
        assert_eq!((first.values, second.values), (vec!["1:"], vec!["2:"]));
        assert!(first.template.len() <= TEMPLATE_BYTES + "<NUM>".len());

        let one_word = "é".repeat(5_000);
        assert!(tree.classify(&one_word).template.len() <= TEMPLATE_BYTES);
    }

    #[test]
    fn lines_that_never_repeat_do_not_pile_up() {
        let mut tree = DrainTree::new();
        for i in 0..5_000u32 {
            let letters = |n: u32| char::from(b'a' + (n % 26) as u8);
            let word = [letters(i), letters(i / 26), letters(i / 676)];
            let word: String = word.iter().collect();
            tree.classify(&format!("{word} {word}x {word}y {word}z"));
        }
        assert!(tree.drain.len() <= MAX_TEMPLATES.get());
        assert!(tree.templates.len() <= 2 * MAX_TEMPLATES.get() + 1);
    }

    #[test]
    fn an_empty_line_has_no_template() {
        assert_eq!(DrainTree::new().classify(" \n").id, 0);
    }
}
