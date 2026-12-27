//! Which installed version of a piece runs a block. A workflow names one
//! version, and this server can have another one. The rules are those of
//! `rankClosestVersions` and `BlockResolver` in TypeScript, with the installed
//! pieces as the only source.
use crate::{CORE, Engine, Step, Trigger, Workflow};
use semver::{BuildMetadata, Version};
use serde::{Deserialize, Serialize};
use std::{cmp::Reverse, collections::BTreeSet};

/// These pieces belong to the host. The installed one runs, whatever the
/// workflow names.
const REACTOR: &str = "@powerhousedao/piece-reactor";

/// How the version that runs fits the one that the workflow names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VersionMatch {
    Exact,
    /// At least the named one, without a breaking change in between.
    Compatible,
    /// Older, or with a breaking change.
    Fallback,
    /// A piece of the host.
    Installed,
    Missing,
}
/// The version of a piece that runs a block.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Fit {
    /// Empty if no installed version has the block.
    pub version: Option<String>,
    pub matched: VersionMatch,
    /// What there is to say about any other match than an exact one.
    pub note: Option<String>,
}
impl Fit {
    /// What the record of a step has. An exact match needs no words.
    pub fn parts(
        found: Option<Self>,
        named: &str,
    ) -> (String, Option<VersionMatch>, Option<String>) {
        let version = found.as_ref().and_then(|found| found.version.clone());
        let found = found.filter(|found| found.matched != VersionMatch::Exact);
        let (matched, note) = found.map_or((None, None), |f| (Some(f.matched), f.note));
        (version.unwrap_or_else(|| named.into()), matched, note)
    }
    /// For a piece of the host. `found` is the version with the block, and
    /// `own` is the one to name without it.
    pub fn installed(
        piece: &str,
        (kind, name): (&str, &str),
        wanted: &str,
        found: Option<&str>,
        own: &str,
    ) -> Self {
        let Some(version) = found else {
            return Self::missing(lacks(piece, own, kind, name));
        };
        let note = format!("Runs the installed {version}; the block pins {wanted}");
        Self {
            version: Some(version.into()),
            matched: VersionMatch::Installed,
            note: (version != wanted).then_some(note),
        }
    }
    fn missing(note: String) -> Self {
        Self {
            version: None,
            matched: VersionMatch::Missing,
            note: Some(note),
        }
    }
}

pub(crate) fn is_host_bound(piece: &str) -> bool {
    piece == CORE || piece == REACTOR
}
/// A complete version, without the `v` or the range that npm also accepts.
fn exact(text: &str) -> Option<Version> {
    Version::parse(text).ok()
}
/// Build metadata does not count, as in the specification.
fn order(version: &Version) -> Version {
    Version {
        build: BuildMetadata::EMPTY,
        ..version.clone()
    }
}
/// The part of a version that changes with a breaking change.
fn line(version: &Version) -> (u64, Option<u64>) {
    let minor = (version.major == 0).then_some(version.minor);
    (version.major, minor)
}
/// The versions from the closest to the farthest.
fn rank<'a>(
    wanted: &Version,
    available: impl IntoIterator<Item = &'a str>,
) -> Vec<(&'a str, VersionMatch)> {
    let known = available
        .into_iter()
        .filter_map(|text| Some((text, exact(text)?)));
    let mut ranked: Vec<_> = known
        .map(|(text, version)| {
            let same_line = line(&version) == line(wanted);
            let own = order(&version);
            let (place, matched) = match (same_line, own >= order(wanted)) {
                _ if version == *wanted => (0, VersionMatch::Exact),
                (true, true) => (1, VersionMatch::Compatible),
                (true, false) => (2, VersionMatch::Fallback),
                (false, _) => (3, VersionMatch::Fallback),
            };
            ((place, Reverse(own)), text, matched)
        })
        .collect();
    ranked.sort_by(|a, b| a.0.cmp(&b.0));
    let ranked = ranked.into_iter();
    ranked.map(|(_, text, matched)| (text, matched)).collect()
}
fn lacks(piece: &str, version: &str, kind: &str, name: &str) -> String {
    format!("{piece}@{version} has no {kind} \"{name}\"")
}
/// `kind` is `action` or `trigger`. `has` says whether a version has the block.
fn resolve(
    piece: &str,
    wanted: &str,
    (kind, name): (&str, &str),
    available: &BTreeSet<&str>,
    has: impl Fn(&str) -> bool,
) -> Fit {
    let lacks = |version: &str| lacks(piece, version, kind, name);
    let host_bound = is_host_bound(piece);
    // A piece of the host in Rust can have any text as its version.
    if !host_bound && available.contains(wanted) && has(wanted) {
        return Fit {
            version: Some(wanted.into()),
            matched: VersionMatch::Exact,
            note: None,
        };
    }
    if available.is_empty() {
        return Fit::missing(format!("No source has the piece {piece}"));
    }
    if host_bound {
        let mut versions: Vec<_> = available.iter().copied().collect();
        versions.sort_by_key(|text| (*text != wanted, Reverse(exact(text).as_ref().map(order))));
        let found = versions.iter().copied().find(|version| has(version));
        return Fit::installed(piece, (kind, name), wanted, found, versions[0]);
    }
    let Some(parsed) = exact(wanted) else {
        return Fit::missing(match available.contains(wanted) {
            true => lacks(wanted),
            false => format!(
                "{piece} {kind} \"{name}\" pins \"{wanted}\", which is not an exact semver version"
            ),
        });
    };
    let ranked = rank(&parsed, available.iter().copied());
    let mut skipped = vec![];
    for (version, matched) in &ranked {
        if !has(version) {
            skipped.push(format!("Skipped {version}: it has no {kind} \"{name}\""));
            continue;
        }
        let mut notes = vec![format!(
            "Pinned {wanted} is not available; runs {version} from local"
        )];
        notes.append(&mut skipped);
        return Fit {
            version: Some((*version).into()),
            matched: *matched,
            note: Some(notes.join(". ")),
        };
    }
    let versions: Vec<_> = ranked.iter().map(|(version, _)| *version).collect();
    Fit::missing(match versions[..] {
        [] => format!("No source has the piece {piece}"),
        [one] => lacks(one),
        _ => format!(
            "{piece} has no {kind} \"{name}\" in {}",
            versions.join(", ")
        ),
    })
}

impl Engine {
    /// The installed version that runs this block.
    pub(crate) fn resolve_block(&self, kind: &str, piece: &str, wanted: &str, name: &str) -> Fit {
        let own = |(of, version): (&'_ String, &'_ String)| (of == piece).then(|| version.clone());
        let installed = self.installed();
        let blocks = installed
            .blocks
            .keys()
            .map(|(piece, version, _)| (piece, version));
        let triggers = installed.triggers.keys();
        let triggers = triggers.map(|(piece, version, _)| (piece, version));
        let pieces = installed.pieces.keys();
        let pieces = pieces.map(|(piece, version)| (piece, version));
        let versions: BTreeSet<_> = blocks
            .chain(triggers)
            .chain(pieces)
            .filter_map(own)
            .collect();
        let versions = versions.iter().map(String::as_str).collect();
        resolve(piece, wanted, (kind, name), &versions, |version| {
            let key = (piece.into(), version.into(), name.into());
            match kind {
                "trigger" => installed.triggers.contains_key(&key),
                _ => installed.blocks.contains_key(&key),
            }
        })
    }
    /// How the version of a step fits. None for a step of the core piece, which
    /// has the version of the server.
    pub(crate) fn step_version(&self, step: &Step) -> Option<Fit> {
        (step.piece_name != CORE).then(|| {
            let (piece, version) = (&step.piece_name, &step.piece_version);
            self.resolve_block("action", piece, version, &step.action_name)
        })
    }
    /// Tell the operator which steps do not run on the version they name.
    pub(crate) fn report_versions(&self, flow: &Workflow) {
        let d = &flow.definition;
        let steps = d.steps.iter().filter(|step| step.skip != Some(true));
        let steps = steps.map(|step| (step.key.as_str(), self.step_version(step)));
        let trigger = d.trigger.iter();
        let trigger = trigger.map(|t| ("trigger", self.trigger_version(t)));
        for (step, found) in trigger.chain(steps) {
            let Some(Fit { matched, note, .. }) = found else {
                continue;
            };
            let note = note.unwrap_or_default();
            match matched {
                VersionMatch::Fallback | VersionMatch::Missing => {
                    tracing::warn!(workflow = flow.id, step, "{note}")
                }
                VersionMatch::Compatible => tracing::info!(workflow = flow.id, step, "{note}"),
                _ => {}
            }
        }
    }
    pub(crate) fn trigger_version(&self, t: &Trigger) -> Option<Fit> {
        (t.piece_name != CORE).then(|| {
            let (piece, version) = (&t.piece_name, &t.piece_version);
            self.resolve_block("trigger", piece, version, &t.trigger_name)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn found(wanted: &str, available: &[&str]) -> Vec<String> {
        let wanted = exact(wanted).unwrap();
        let ranked = rank(&wanted, available.iter().copied()).into_iter();
        ranked
            .map(|(version, matched)| format!("{version} {matched:?}"))
            .collect()
    }
    /// The cases of `block-type.test.ts`, and what the server adds.
    #[test]
    fn the_closest_version_comes_first() {
        let available = [
            "1.3.0", "0.9.0", "1.2.5", "2.0.0", "1.2.0", "v1.4.0", "1", "2.1.0",
        ];
        assert_eq!(
            found("1.2.5", &available),
            [
                "1.2.5 Exact",
                "1.3.0 Compatible",
                "1.2.0 Fallback",
                "2.1.0 Fallback",
                "2.0.0 Fallback",
                "0.9.0 Fallback"
            ]
        );
        // A minor version can break something before 1.0.0.
        assert_eq!(
            found("0.13.7", &["0.14.0", "0.13.8", "0.13.6", "0.13.10"]),
            [
                "0.13.10 Compatible",
                "0.13.8 Compatible",
                "0.13.6 Fallback",
                "0.14.0 Fallback"
            ]
        );
        assert_eq!(
            found("1.0.0", &["1.0.0-beta.2", "1.0.0+build"]),
            ["1.0.0+build Compatible", "1.0.0-beta.2 Fallback"]
        );
    }
    #[test]
    fn a_note_says_what_runs() {
        let with = |piece: &str, wanted: &str, available: &[&str], has: &[&str]| {
            let available = available.iter().copied().collect();
            let found = resolve(piece, wanted, ("action", "send"), &available, |version| {
                has.contains(&version)
            });
            let version = found.version.unwrap_or_default();
            (version, found.matched, found.note.unwrap_or_default())
        };
        use VersionMatch::*;
        let case =
            |version: &str, matched, note: &str| (version.to_owned(), matched, note.to_owned());
        let all = ["0.13.8", "0.13.9"];
        assert_eq!(
            with("mail", "0.13.8", &all, &all),
            case("0.13.8", Exact, "")
        );
        let note = "Pinned 0.13.7 is not available; runs 0.13.8 from local. Skipped 0.13.9: it has no action \"send\"";
        assert_eq!(
            with("mail", "0.13.7", &all, &all[..1]),
            case("0.13.8", Compatible, note)
        );
        let note = "mail has no action \"send\" in 0.13.9, 0.13.8";
        assert_eq!(with("mail", "0.13.7", &all, &[]), case("", Missing, note));
        let note = "mail@0.13.8 has no action \"send\"";
        assert_eq!(
            with("mail", "0.13.8", &all[..1], &[]),
            case("", Missing, note)
        );
        let note = "No source has the piece mail";
        assert_eq!(with("mail", "0.13.7", &[], &[]), case("", Missing, note));
        let note = "mail action \"send\" pins \"^0.13.7\", which is not an exact semver version";
        assert_eq!(with("mail", "^0.13.7", &all, &all), case("", Missing, note));
        // A piece in Rust can have such a version, and only a pin on it.
        assert_eq!(with("mail", "1", &["1"], &["1"]), case("1", Exact, ""));
        let note = "Runs the installed 2.0.0; the block pins 1.0.0";
        assert_eq!(
            with(REACTOR, "1.0.0", &["2.0.0"], &["2.0.0"]),
            case("2.0.0", Installed, note)
        );
    }
}
