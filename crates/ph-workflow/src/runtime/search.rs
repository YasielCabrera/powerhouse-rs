//! The search over pieces and their blocks, with the scores of TypeScript.
//! `interop/block-forms.mjs` compares the two.
use std::cmp::Reverse;
use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};

const EXACT: f64 = 4.;
const PREFIX: f64 = 3.;
const INNER: f64 = 1.5;
const FUZZY: f64 = 1.;
/// The name of a piece says most, and its description least.
const PIECE_NAME: f64 = 3.;
const BLOCK_NAME: f64 = 2.;
const BLOCK_DESCRIPTION: f64 = 1.;
const PIECE_ABOUT: f64 = 0.5;

pub(super) fn tokens(text: &str) -> Vec<String> {
    let plain: String = text.nfkd().filter(|c| !is_combining_mark(*c)).collect();
    let plain = plain.to_lowercase();
    let words = plain.split(|c: char| !c.is_alphanumeric());
    let words = words.filter(|word| !word.is_empty());
    words.map(str::to_owned).collect()
}
struct Words {
    words: Vec<String>,
    /// The words run together, so that "googlesheets" finds "Google Sheets".
    compact: String,
}
impl Words {
    fn of<'a>(texts: impl IntoIterator<Item = &'a str>) -> Self {
        let words: Vec<_> = texts.into_iter().flat_map(tokens).collect();
        let compact = words.concat();
        Self { words, compact }
    }
    /// A whole word, its beginning, a part of it, or else one with a typo.
    fn score(&self, token: &str, fuzzy: bool) -> f64 {
        let length = token.chars().count();
        if self.words.iter().any(|word| word == token) {
            return EXACT;
        }
        if self.words.iter().any(|word| word.starts_with(token)) {
            return PREFIX;
        }
        // A part of a word is also a part of all words run together.
        if length >= 3 && self.compact.contains(token) {
            return INNER;
        }
        let max = if length >= 8 { 2 } else { 1 };
        let near = |word: &String| {
            let start: String = word.chars().take(length).collect();
            distance(token, word) <= max || distance(token, &start) <= max
        };
        if fuzzy && length >= 4 && self.words.iter().any(near) {
            return FUZZY;
        }
        0.
    }
}
/// How many characters to insert, to remove, to replace or to swap with the
/// next one.
fn distance(a: &str, b: &str) -> usize {
    let (a, b): (Vec<_>, Vec<_>) = (a.chars().collect(), b.chars().collect());
    let mut before = vec![];
    let mut last: Vec<_> = (0..=b.len()).collect();
    for i in 1..=a.len() {
        let mut row = vec![i];
        for j in 1..=b.len() {
            let replaced = last[j - 1] + usize::from(a[i - 1] != b[j - 1]);
            let mut best = replaced.min(last[j] + 1).min(row[j - 1] + 1);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                let swapped: &Vec<usize> = &before;
                best = best.min(swapped[j - 2] + 1);
            }
            row.push(best);
        }
        before = std::mem::replace(&mut last, row);
    }
    last[b.len()]
}

pub(super) struct Block<'a> {
    pub name: &'a str,
    pub title: &'a str,
    pub description: &'a str,
}
pub(super) struct Piece<'a> {
    pub name: &'a str,
    pub title: &'a str,
    pub description: &'a str,
    pub categories: Vec<&'a str>,
    /// Only those of the kind that somebody looks for.
    pub blocks: Vec<Block<'a>>,
}
pub(super) struct Match {
    pub score: f64,
    /// Every word is in the name of the piece itself.
    pub named: bool,
    /// The positions of the blocks, with the best match first.
    pub blocks: Vec<usize>,
}
impl Piece<'_> {
    /// Each word has to match the piece or the block. None without a block.
    pub fn find(&self, query: &[String]) -> Option<Match> {
        if query.is_empty() {
            return None;
        }
        // "@activepieces/piece-google-sheets" has the words of "google-sheets".
        let slug = self.name.strip_prefix('@').and_then(|n| n.split_once('/'));
        let slug = slug.map_or(self.name, |(_, slug)| slug);
        let slug = slug.strip_prefix("piece-").unwrap_or(slug);
        let name = Words::of([self.title, slug]);
        let names: Vec<_> = query.iter().map(|word| name.score(word, true)).collect();
        let own = self.blocks.iter().map(|block| {
            let name = Words::of([block.title, block.name]);
            let description = Words::of([block.description]);
            let score = |word: &String| {
                let name = BLOCK_NAME * name.score(word, true);
                name.max(BLOCK_DESCRIPTION * description.score(word, false))
            };
            query.iter().map(score).collect::<Vec<_>>()
        });
        let own: Vec<_> = own.collect();
        let blocks = |piece: Vec<f64>| -> Vec<(f64, usize)> {
            let total = |scores: &Vec<f64>| -> Option<f64> {
                let best = piece.iter().zip(scores).map(|(a, b)| a.max(*b));
                best.map(|best| (best > 0.).then_some(best)).sum()
            };
            let scored = own.iter().enumerate();
            let scored = scored.filter_map(|(at, scores)| Some((total(scores)?, at)));
            scored.collect()
        };
        let mut found = blocks(names.iter().map(|score| PIECE_NAME * score).collect());
        if found.is_empty() {
            // Earlier, these words would find every block of the piece.
            let about = std::iter::once(self.description).chain(self.categories.iter().copied());
            let about = Words::of(about);
            let scores = query.iter().zip(&names).map(|(word, name)| {
                (PIECE_NAME * name).max(PIECE_ABOUT * about.score(word, false))
            });
            found = blocks(scores.collect());
        }
        found.sort_by(|a, b| b.0.total_cmp(&a.0));
        let bonus = if tokens(self.title) == query {
            EXACT
        } else {
            0.
        };
        Some(Match {
            score: found.first()?.0 + bonus,
            named: names.iter().all(|score| *score > 0.),
            blocks: found.into_iter().map(|(_, at)| at).collect(),
        })
    }
}
/// The order of two matches. A piece that cannot run comes after its equals.
pub(super) fn order(score: f64, cannot_run: bool, title: &str) -> impl Ord + use<> {
    // The scores are positive multiples of a quarter.
    (
        Reverse((score * 4.) as u64),
        cannot_run,
        title.to_lowercase(),
    )
}

#[test]
fn words_are_found_with_typos_and_accents() {
    assert_eq!(
        tokens("Créer un   e-mail_2"),
        ["creer", "un", "e", "mail", "2"]
    );
    assert_eq!(tokens(" -- "), Vec::<String>::new());
    let words = Words::of(["Google Sheets"]);
    let cases = [
        ("google", EXACT),
        ("goo", PREFIX),
        ("eet", INNER),
        ("googlesheets", INNER),
        ("gogle", FUZZY),
        ("sheest", FUZZY),
        ("ee", 0.),
        ("shoots", 0.),
    ];
    for (token, score) in cases {
        assert_eq!(words.score(token, true), score, "{token}");
    }
    assert_eq!(words.score("gogle", false), 0.);
    // Two mistakes only in a long word.
    let words = Words::of(["spreadsheet"]);
    assert_eq!(words.score("spraedshet", true), FUZZY);
}
