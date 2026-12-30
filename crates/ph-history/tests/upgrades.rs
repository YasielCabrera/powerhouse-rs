//! Upgrades and permissions in one history. The expected values are what the
//! published TypeScript packages store for the same signed operations.
use anyhow::{Context, Result, ensure};
use ph_history::{
    Checkpoint, Creation, Delta, Evidence, GroupMark, History, MemberChange, Membership,
    Projection, Replay,
};
use ph_model::{Model, ModelBuilder, ModelType, Registry};
use ph_signing::Identity;
use ph_wire::{AUTH, Action, DOCUMENT, DocumentKey, GLOBAL, Operation, millis_iso, parse_millis};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const KIND: &str = "lab/steps";
pub const ALICE: &str = "0x00000000000000000000000000000000000000aa";
pub const BOB: &str = "0x00000000000000000000000000000000000000bb";

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Steps {
    entries: Vec<String>,
    seen: i64,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Note {
    text: String,
}

/// Each entry names the version that reduced it, and each run of a migration
/// leaves a mark.
fn steps(version: u32) -> Result<Model> {
    let model = ModelBuilder::new(KIND, "Steps", version, Steps::default())
        .global::<Note>("note", "note", move |s, i, _| {
            s.entries.push(format!("{version}:{}", i.text));
            Ok(())
        })
        .build()?;
    Ok(match version {
        1 => model,
        _ => model.with_upgrade(version - 1, move |doc, _| {
            let mut next = doc.clone();
            let state = &mut next["state"][GLOBAL];
            state["seen"] = json!(state["seen"].as_i64().unwrap() + 100);
            let entries = state["entries"].as_array_mut().unwrap();
            entries.push(json!(format!("|{version}")));
            Ok(next)
        }),
    })
}

pub struct Lab {
    pub registry: Registry,
    creator: Identity,
    pub key: DocumentKey,
    start: i64,
    pub history: History,
    pub evidence: Evidence,
}
impl Lab {
    pub fn new() -> Result<Self> {
        let mut registry = Registry::new();
        registry.register_all([steps(1)?, steps(2)?, steps(3)?])?;
        let creator = Identity::ephemeral();
        let created = Creation::default().prepare(&steps(1)?, &creator)?;
        let mut lab = Self {
            registry,
            creator,
            start: parse_millis(&created.actions[0].timestamp_utc_ms)?,
            key: created.key,
            history: History::default(),
            evidence: Evidence::default(),
        };
        for action in created.actions {
            lab.push(ALICE, action)?;
        }
        Ok(lab)
    }
    pub fn push(&mut self, who: &str, action: Action) -> Result<()> {
        self.add(who, action).map(|_| ())
    }
    fn add(&mut self, who: &str, action: Action) -> Result<Delta> {
        let id = action.operation_id(&self.key);
        self.evidence.bindings.insert(id, who.into());
        store(&mut self.history, &self.key, vec![action])
    }
    pub fn at(&self, time: i64, mut action: Action) -> Result<Action> {
        action.timestamp_utc_ms = millis_iso(self.start + time)?;
        Ok(action)
    }
    pub fn note(&mut self, who: &str, time: i64, text: &str) -> Result<()> {
        let action = self.at(time, Action::new("NOTE", json!({"text":text})))?;
        self.push(who, action)
    }
    fn sign(&self, time: i64, kind: &str, input: Value) -> Result<Action> {
        let mut action = self.at(time, Action::scoped(AUTH, kind, input))?;
        let (id, branch) = (&self.key.document_id, &self.key.branch);
        self.creator.sign_for(id, branch, &mut action, "")?;
        Ok(action)
    }
    fn auth(&mut self, time: i64, kind: &str, input: Value) -> Result<()> {
        let action = self.sign(time, kind, input)?;
        self.push(ALICE, action)
    }
    /// Alice can do everything, and Bob can edit as far as `where` allows it.
    pub fn share(&mut self, time: i64, condition: Option<Value>) -> Result<()> {
        let mut bob = grant("b", BOB, json!({"can":"execute","scope":GLOBAL}));
        if let Some(condition) = condition {
            bob["where"] = condition;
        }
        let grants = [grant("a", ALICE, json!({"can":"execute"})), bob];
        self.auth(
            time,
            "INITIALIZE_AUTH",
            json!({"version":1,"grants":grants}),
        )
    }
    fn upgrading(&self, time: i64, [from, to]: [u64; 2], revision: Value) -> Result<Action> {
        let mut input = json!({"documentId":self.key.document_id,"model":KIND,
            "fromVersion":from,"toVersion":to});
        if !revision.is_null() {
            input["revision"] = revision;
        }
        self.at(time, Action::scoped(DOCUMENT, "UPGRADE_DOCUMENT", input))
    }
    fn upgrade(&mut self, who: &str, time: i64, to: [u64; 2], revision: Value) -> Result<()> {
        let action = self.upgrading(time, to, revision)?;
        self.push(who, action)
    }
    pub fn derive(&self) -> Result<Projection> {
        crate::batch::compare(&self.registry, &self.key, &self.history, &self.evidence)
    }
    fn checkpoint(&self, p: &Projection) -> Result<Option<Checkpoint>> {
        Checkpoint::from_projection(p, Default::default(), self.evidence.marks())
    }
}
fn store(history: &mut History, key: &DocumentKey, actions: Vec<Action>) -> Result<Delta> {
    let delta = history.plan(key, actions, 1_000)?;
    for row in &delta.rows {
        history.push(row.clone())?;
    }
    Ok(delta)
}
fn grant(id: &str, who: &str, capability: Value) -> Value {
    json!({"id":id,"effect":"allow","description":"","principal":{"address":who},
        "capability":capability})
}
pub fn entries(p: &Projection) -> String {
    let entries = p.document.state[GLOBAL]["entries"].as_array().unwrap();
    let entries: Vec<_> = entries.iter().filter_map(Value::as_str).collect();
    format!(
        "v{} {} #{}",
        p.document.version(),
        entries.join(" "),
        p.document.state[GLOBAL]["seen"]
    )
}
pub fn denied(p: &Projection) -> Vec<&str> {
    let rows = p.rows.iter().filter(|row| row.denied_reason.is_some());
    rows.map(|row| {
        row.action.input["text"]
            .as_str()
            .unwrap_or(&row.action.kind)
    })
    .collect()
}

/// The revision of an upgrade selects reducers. Time selects permissions.
#[test]
fn an_edit_before_the_removal_of_a_right_keeps_it() -> Result<()> {
    let mut lab = Lab::new()?;
    lab.share(2, None)?;
    lab.note(ALICE, 3, "one")?;
    lab.note(ALICE, 4, "two")?;
    lab.auth(7, "REMOVE_GRANT", json!({"id":"b"}))?;
    lab.upgrade(ALICE, 10, [1, 2], json!({GLOBAL:2,AUTH:2}))?;
    lab.note(BOB, 5, "late")?;
    lab.note(BOB, 12, "after")?;
    let p = lab.derive()?;
    assert_eq!(denied(&p), ["after"]);
    // The late edit has the index 2, so the version 2 reduces it.
    assert_eq!(entries(&p), "v2 1:one 1:two |2 2:late #100");
    assert!(lab.checkpoint(&p)?.is_some());
    Ok(())
}

#[test]
fn a_refused_upgrade_changes_no_later_decision() -> Result<()> {
    let mut lab = Lab::new()?;
    lab.share(2, None)?;
    lab.note(ALICE, 3, "one")?;
    let far = 1_000_000_000;
    lab.upgrade(BOB, 5, [1, 2], json!({GLOBAL:far,AUTH:1}))?;
    lab.auth(7, "REMOVE_GRANT", json!({"id":"b"}))?;
    lab.note(BOB, 6, "before")?;
    lab.note(BOB, 9, "after")?;
    let p = lab.derive()?;
    assert_eq!(denied(&p), ["UPGRADE_DOCUMENT", "after"]);
    assert_eq!(entries(&p), "v1 1:one 1:before #0");
    // Only the refused row of this scope has the hash of the state that stands.
    let rows = p.rows.iter().filter(|row| row.action.scope == DOCUMENT);
    let hashes: Vec<_> = rows.map(|row| row.hash.as_str()).collect();
    assert_eq!(hashes, ["", "", "xY7c9LTQetDEgrquYl+LpCjZufE="]);
    // Nor does it keep the document from a checkpoint.
    assert!(lab.checkpoint(&p)?.is_some());
    Ok(())
}

#[test]
fn a_deletion_also_counts_from_its_time() -> Result<()> {
    let mut lab = Lab::new()?;
    lab.note(ALICE, 3, "one")?;
    lab.upgrade(ALICE, 10, [1, 2], json!({GLOBAL:5}))?;
    let input = json!({"documentId":lab.key.document_id});
    let delete = lab.at(15, Action::scoped(DOCUMENT, "DELETE_DOCUMENT", input))?;
    lab.push(ALICE, delete)?;
    lab.note(ALICE, 12, "before")?;
    lab.note(ALICE, 20, "after")?;
    let p = lab.derive()?;
    assert_eq!(denied(&p), ["after"]);
    assert_eq!(entries(&p), "v2 1:one 1:before |2 #100");
    Ok(())
}

#[test]
fn each_accepted_upgrade_runs_once() -> Result<()> {
    let base = |times: &[(i64, [u64; 2])]| {
        let mut lab = Lab::new()?;
        lab.note(ALICE, 3, "one")?;
        for (time, to) in times {
            lab.upgrade(ALICE, *time, *to, json!({GLOBAL:1}))?;
        }
        lab.note(ALICE, 12, "two")?;
        let p = lab.derive()?;
        assert!(denied(&p).is_empty());
        anyhow::Ok((entries(&p), lab.checkpoint(&p)?.is_some()))
    };
    // The order of arrival does not matter.
    let twice = ("v2 1:one |2 |2 2:two #200".to_owned(), true);
    assert_eq!(base(&[(10, [1, 2]), (11, [1, 2])])?, twice);
    assert_eq!(base(&[(11, [1, 2]), (10, [1, 2])])?, twice);
    let chain = ("v3 1:one |2 |3 3:two #200".to_owned(), true);
    assert_eq!(base(&[(10, [1, 2]), (11, [2, 3])])?, chain);
    let higher = ("v3 1:one |2 |2 |3 3:two #300".to_owned(), true);
    assert_eq!(base(&[(10, [1, 2]), (11, [1, 3])])?, higher);
    // The last one in time names the version. No edit then reaches the
    // version 3, so every edit comes before its migration.
    let lower = ("v2 1:one 2:two |2 |3 |2 #300".to_owned(), false);
    assert_eq!(base(&[(10, [1, 3]), (11, [1, 2])])?, lower);
    Ok(())
}

/// A condition reads the document as the first version reduces it.
/// The second run of a migration gets the result of the first one.
#[test]
fn a_second_run_needs_a_migration_that_accepts_its_result() -> Result<()> {
    #[derive(Default, Serialize, Deserialize, ModelType)]
    struct Named {
        name: String,
    }
    let renamed = |accepts: bool| {
        let model = ModelBuilder::new(KIND, "Steps", 2, Named::default()).build()?;
        let model = model.with_upgrade(1, move |doc, _| {
            let mut next = doc.clone();
            for bag in ["state", "initialState"] {
                let state = &mut next[bag][GLOBAL];
                if !accepts || state["name"].is_null() {
                    *state = json!({"name": state["seen"].as_i64().map(|n| n.to_string())});
                }
            }
            Ok(next)
        });
        anyhow::Ok(model)
    };
    let mut lab = Lab::new()?;
    for time in [10, 11] {
        lab.upgrade(ALICE, time, [1, 2], Value::Null)?;
    }
    let mut derive = |accepts| {
        lab.registry = Registry::new();
        lab.registry.register_all([steps(1)?, renamed(accepts)?])?;
        lab.derive()
    };
    assert_eq!(derive(true)?.document.state[GLOBAL], json!({"name":"0"}));
    let error = derive(false).err().context("the migration lost the name")?;
    assert!(format!("{error:#}").contains("invalid state after upgrade"));
    Ok(())
}

#[test]
fn a_condition_reads_the_state_without_the_upgrade() -> Result<()> {
    for (seen, refused) in [(0, false), (100, true)] {
        let mut lab = Lab::new()?;
        let condition = json!({"eq":[{"attr":"doc.global.seen"},{"lit":seen}]});
        lab.share(2, Some(condition))?;
        lab.note(ALICE, 3, "one")?;
        lab.upgrade(ALICE, 10, [1, 2], json!({GLOBAL:1,AUTH:1}))?;
        lab.note(BOB, 12, "bob")?;
        let p = lab.derive()?;
        assert_eq!(!denied(&p).is_empty(), refused);
        let expected = if refused {
            "v2 1:one |2 #100"
        } else {
            "v2 1:one |2 2:bob #100"
        };
        assert_eq!(entries(&p), expected);
        assert!(lab.checkpoint(&p)?.is_none());
    }
    Ok(())
}

/// An undo in the scope rebuilds it with the same version for each edit.
#[test]
fn an_undo_keeps_the_version_of_each_edit() -> Result<()> {
    let mut lab = Lab::new()?;
    lab.note(ALICE, 3, "one")?;
    lab.note(ALICE, 4, "two")?;
    lab.upgrade(ALICE, 10, [1, 2], json!({GLOBAL:3}))?;
    lab.upgrade(ALICE, 11, [1, 2], json!({GLOBAL:3}))?;
    lab.note(ALICE, 5, "three")?;
    lab.note(ALICE, 12, "four")?;
    assert_eq!(
        entries(&lab.derive()?),
        "v2 1:one 1:two 1:three |2 |2 2:four #200"
    );
    let streams = lab.history.stream(GLOBAL);
    let target = streams.iter().find(|op| op.action.input["text"] == "two");
    let target = target.context("missing edit")?.action.id.clone();
    let undo = lab.at(20, Action::new("RETRACT", json!({"target":target})))?;
    lab.push(ALICE, undo)?;
    assert_eq!(
        entries(&lab.derive()?),
        "v2 1:one 1:three |2 |2 2:four #200"
    );
    Ok(())
}

/// Numbers that are the same in each run.
struct Dice(u64);
impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % sides
    }
    fn pick<const N: usize, T: Copy>(&mut self, from: [T; N]) -> T {
        from[self.roll(N as u64) as usize]
    }
}

impl Lab {
    /// The members of the group that some grants name.
    fn change_members(
        &mut self,
        time: i64,
        changes: &mut Vec<MemberChange>,
        joins: bool,
    ) -> Result<()> {
        let id = format!("member-{}", changes.len());
        let bob = vec![BOB.to_owned()];
        let (added, removed) = if joins { (bob, vec![]) } else { (vec![], bob) };
        changes.push(MemberChange {
            timestamp: millis_iso(self.start + time)?,
            action_id: id.clone(),
            operation_id: id,
            added,
            removed,
        });
        changes.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
        let count = u32::try_from(changes.len())?;
        let mark = GroupMark {
            generation: count,
            changes: count,
        };
        let members = Membership::new(mark, changes.clone())?;
        self.evidence.groups.insert("team".into(), members);
        Ok(())
    }
    /// The next action. Only policies always come in the order of time.
    fn any_action(
        &self,
        dice: &mut Dice,
        seen: &Projection,
        now: i64,
        time: i64,
        bob: &Value,
    ) -> Result<Action> {
        match dice.roll(16) {
            0 | 1 => {
                let everyone = json!({"can":"execute"});
                let mut team = grant("g", BOB, everyone.clone());
                team["principal"] = json!({"group":"team"});
                let grants = [grant("a", ALICE, everyone), bob.clone(), team];
                self.sign(now, "INITIALIZE_AUTH", json!({"version":1,"grants":grants}))
            }
            2 => {
                let id = dice.pick(["b", "g"]);
                self.sign(now, "REMOVE_GRANT", json!({"id":id}))
            }
            3 => self.sign(now, "SET_GRANT", json!({"grant":bob})),
            4 | 5 => {
                let from = 1 + dice.roll(2);
                let to = from + 1 + dice.roll(3 - from);
                let mut revision = json!(seen.document.revisions);
                match dice.roll(6) {
                    0 => revision[GLOBAL] = json!(1_000_000),
                    1 => revision[GLOBAL] = json!(dice.roll(6)),
                    2 => revision = Value::Null,
                    _ => {}
                }
                self.upgrading(time, [from, to], revision)
            }
            6 => {
                let targets = &seen.targets[GLOBAL];
                let target = targets
                    .undo_target
                    .as_ref()
                    .or(targets.redo_target.as_ref());
                let input = json!({"target":target.map_or("unknown", String::as_str)});
                self.at(time, Action::new("RETRACT", input))
            }
            _ => self.at(time, Action::new("NOTE", json!({"text":now.to_string()}))),
        }
    }
}

/// Append the operations again about which `now` decides in another way than
/// `before`, as a store does it. `delta` has what the last action added.
fn write_again(
    history: &mut History,
    mut delta: Delta,
    before: &Projection,
    now: &Projection,
) -> Result<bool> {
    let added: BTreeSet<_> = delta.rows.iter().map(|row| row.id.clone()).collect();
    let old = before.rows.iter().map(|row| (&row.id, &row.denied_reason));
    let old: BTreeMap<_, _> = old.collect();
    let mut changed = BTreeMap::new();
    for row in now.rows.iter().filter(|row| !added.contains(&row.id)) {
        if old
            .get(&row.id)
            .is_some_and(|old| **old != row.denied_reason)
        {
            let first = changed.entry(row.action.scope.clone()).or_insert(row.index);
            *first = row.index.min(*first);
        }
    }
    history.write_again(&mut delta, &changed)?;
    Ok(!changed.is_empty())
}

/// Compare a projection with the one of a log without copies.
fn same_state(lab: &Lab, seen: &Projection, plain: &History) -> Result<()> {
    let other = Replay::new(&lab.registry).derive(&lab.key, plain, &lab.evidence)?;
    ensure!(
        entries(seen) == entries(&other),
        "{} is not {}",
        entries(seen),
        entries(&other)
    );
    let rows = |p: &Projection| -> BTreeMap<_, _> {
        let row = |row: &Operation| {
            (
                row.denied_reason.clone(),
                row.error.clone(),
                row.hash.clone(),
            )
        };
        p.rows.iter().map(|op| (op.id.clone(), row(op))).collect()
    };
    ensure!(seen.document.state == other.document.state, "other state");
    ensure!(rows(seen) == rows(&other), "other results");
    Ok(())
}

/// Two peers get the same operations. One got the removal of a right after the
/// edits, so its log has some of them again. The migration still comes between
/// the same edits, also for an upgrade that counted these copies.
#[test]
fn a_new_decision_moves_no_edit_over_an_upgrade() -> Result<()> {
    // The times of the upgrade and of the removal. The upgrade arrives first or
    // last, and in the second case its author can have the copies or not.
    for (upgrade_first, counted) in [(true, 3), (false, 3), (false, 5)] {
        let mut lab = Lab::new()?;
        lab.evidence.groups.clear();
        let mut changes = vec![];
        lab.change_members(1, &mut changes, true)?;
        let mut team = grant("g", BOB, json!({"can":"execute"}));
        team["principal"] = json!({"group":"team"});
        let grants =
            json!({"version":1,"grants":[grant("a", ALICE, json!({"can":"execute"})),team]});
        lab.auth(2, "INITIALIZE_AUTH", grants)?;
        for (who, time, text) in [(ALICE, 3, "one"), (BOB, 6, "two"), (ALICE, 7, "three")] {
            lab.note(who, time, text)?;
        }
        let upgrade =
            |lab: &mut Lab| lab.upgrade(ALICE, 10, [1, 2], json!({GLOBAL:counted,AUTH:1}));
        if upgrade_first {
            upgrade(&mut lab)?;
        }
        let mut plain = lab.history.clone();
        let before = lab.derive()?;
        lab.change_members(5, &mut changes, false)?;
        let now = lab.derive()?;
        assert!(write_again(
            &mut lab.history,
            Delta::default(),
            &before,
            &now
        )?);
        assert_eq!(lab.history.stream(GLOBAL).len(), 5);
        if !upgrade_first {
            upgrade(&mut lab)?;
        }
        // The other peer gets what came after the removal in the same order.
        lab.note(ALICE, 12, "four")?;
        lab.note(ALICE, 13, "five")?;
        lab.note(ALICE, 14, "six")?;
        let known: BTreeSet<_> = plain.streams.values().flatten().map(|op| &op.id).collect();
        let rest = lab.history.streams.values().flatten();
        let rest = rest.filter(|op| !known.contains(&op.id));
        let rest: Vec<_> = rest.map(|op| op.action.clone()).collect();
        store(&mut plain, &lab.key, rest)?;
        let expected = "v2 1:one 1:three |2 2:four 2:five 2:six #100";
        let mine = lab.derive()?;
        assert_eq!(entries(&mine), expected, "{upgrade_first} {counted}");
        let other = Replay::new(&lab.registry).derive(&lab.key, &plain, &lab.evidence)?;
        assert_eq!(entries(&other), expected, "{upgrade_first} {counted}");
        assert_eq!(denied(&mine), ["two"]);
        // A late edit moves the edits after it, as before.
        lab.note(ALICE, 4, "late")?;
        let moved = "v2 1:one |2 2:late 2:three 2:four 2:five 2:six #100";
        assert_eq!(entries(&lab.derive()?), moved, "{upgrade_first} {counted}");
    }
    Ok(())
}

/// Continue each history from its checkpoints, and compare every step with a
/// full replay. A log without the copies of a changed decision gives the same.
#[test]
fn generated_histories_append_as_they_replay() -> Result<()> {
    let (mut appended, mut upgraded, mut refused, mut undone) = (0, 0, 0, 0);
    let mut again = 0;
    for seed in 0..60 {
        // In the second half the rights of Bob depend on the group, and
        // the changes of the group come late.
        let grouped = seed >= 30;
        let mut dice = Dice(seed);
        let mut lab = Lab::new()?;
        let mut bob = grant(
            "b",
            BOB,
            json!({"can":"execute","scope":dice.pick([GLOBAL, "*"])}),
        );
        if dice.roll(6) == 0 {
            bob["where"] = json!({"lt":[{"attr":"doc.global.seen"},{"lit":100}]});
        }
        if grouped {
            bob["principal"] = json!({"group":"team"});
        }
        let mut changes = vec![];
        lab.change_members(1, &mut changes, true)?;
        if grouped {
            let grants = [grant("a", ALICE, json!({"can":"execute"})), bob.clone()];
            lab.auth(2, "INITIALIZE_AUTH", json!({"version":1,"grants":grants}))?;
        }
        let mut before = lab.derive()?;
        let mut plain = lab.history.clone();
        for step in 1..=40 {
            let at = format!("seed {seed} step {step}");
            let now = 100 + step * 10;
            let time = now - dice.pick([0, 0, 0, 5, 50, 90]);
            if dice.roll(if grouped { 6 } else { 16 }) == 0 {
                let time = if grouped { time - 60 } else { time };
                lab.change_members(time, &mut changes, dice.roll(2) == 0)?;
                let now = lab.derive()?;
                let none = Delta::default();
                again += usize::from(write_again(&mut lab.history, none, &before, &now)?);
                before = lab.derive()?;
                same_state(&lab, &before, &plain).context(at)?;
                continue;
            }
            let action = lab.any_action(&mut dice, &before, now, time, &bob)?;
            let who = if action.scope == AUTH {
                ALICE
            } else {
                dice.pick([ALICE, BOB])
            };
            let checkpoint = lab.checkpoint(&before)?;
            let delta = lab.add(who, action.clone())?;
            store(&mut plain, &lab.key, vec![action.clone()])?;
            let full = lab.derive()?;
            same_state(&lab, &full, &plain).with_context(|| at.clone())?;
            upgraded += usize::from(full.document.version() > 1);
            refused += usize::from(denied(&full).contains(&"UPGRADE_DOCUMENT"));
            undone += usize::from(action.kind == "RETRACT");
            if let Some(known) = checkpoint
                && let Some(suffix) = Replay::new(&lab.registry).append_new(
                    &known,
                    before.document.clone(),
                    &before.targets,
                    &[action],
                    &lab.evidence,
                )?
            {
                appended += 1;
                assert_eq!(suffix.projection.document, full.document, "{at}");
                assert_eq!(suffix.projection.targets, full.targets, "{at}");
                assert_eq!(suffix.projection.rows.last(), full.rows.last(), "{at}");
                assert_eq!(Some(suffix.next), lab.checkpoint(&full)?, "{at}");
            }
            let more = write_again(&mut lab.history, delta, &before, &full)?;
            again += usize::from(more);
            before = if more { lab.derive()? } else { full };
            same_state(&lab, &before, &plain).context(at)?;
        }
    }
    println!(
        "{appended} appended, {upgraded} upgraded, {refused} refused, {undone} undone, \
         {again} again"
    );
    assert!(appended > 100 && upgraded > 100 && refused > 20 && undone > 20 && again > 40);
    Ok(())
}
