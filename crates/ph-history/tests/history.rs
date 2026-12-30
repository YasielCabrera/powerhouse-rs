use ph_history::{
    History, Retractions, grouped_targets, positional, recent_targets, targets, undoable,
};
use ph_wire::{Action, DocumentKey, Operation};
use serde_json::json;

fn make(id: &str, target: Option<&str>) -> Action {
    let mut a = if let Some(target) = target {
        Action::new("RETRACT", json!({"target":target}))
    } else {
        Action::new("APPEND", json!({"id":id}))
    };
    a.id = id.into();
    a.timestamp_utc_ms = "2025-01-01T00:00:00.001Z".into();
    a
}

fn insert(h: &mut History, a: Action) -> anyhow::Result<()> {
    for row in h.plan(&DocumentKey::main("d"), vec![a], 20)?.rows {
        h.push(row)?
    }
    Ok(())
}

#[test]
fn nested_rewinds_keep_one_occurrence_even_on_redelivery() {
    let mut h = History::default();
    for id in ["h", "e", "g", "a", "e", "f", "c", "b", "d", "h"] {
        insert(&mut h, make(id, None)).unwrap();
    }
    assert_eq!(
        h.effective()
            .iter()
            .map(|op| op.action.id.as_str())
            .collect::<String>(),
        "abcdefgh"
    );
    assert!(h.stream("global").iter().any(|r| r.skip > 2));
    let mut edited = make("h", None);
    edited.input = json!({"bad":true});
    assert!(insert(&mut h, edited).is_err());
}

#[test]
fn targets_follow_forward_references_cycles_and_retracted_retractions() {
    let mut h = History::default();
    for (id, reference) in [
        ("a", Some("d")),
        ("b", Some("c")),
        ("c", Some("b")),
        ("d", None),
        ("e", Some("a")),
        ("f", Some("g")),
        ("g", None),
        ("h", Some("h")),
    ] {
        insert(&mut h, make(id, reference)).unwrap();
    }
    let rows = h.effective();
    let graph = Retractions::resolve(&rows);
    assert_eq!(graph.suppressed, ["a", "g"].into_iter().collect());
    let t = targets(&rows, &["d".into()].into_iter().collect());
    assert_eq!(t.undo_target.as_deref(), Some("d"));
    assert_eq!(t.redo_target.as_deref(), Some("f"));
}
#[test]
fn group_retracts_content_without_replaying_undo_commands() {
    let mut h = History::default();
    for id in ["a", "b~ug:X", "c~ug:X"] {
        insert(&mut h, make(id, None)).unwrap();
    }
    let applied = ["a".into(), "b~ug:X".into(), "c~ug:X".into()]
        .into_iter()
        .collect();
    assert_eq!(
        grouped_targets(&h.effective(), &applied, false),
        ["c~ug:X", "b~ug:X"]
    );
    insert(&mut h, make("d", Some("c~ug:X"))).unwrap();
    insert(&mut h, make("e", Some("b~ug:X"))).unwrap();
    assert_eq!(grouped_targets(&h.effective(), &applied, true), ["e", "d"]);
}
#[test]
fn the_last_rows_tell_when_an_undo_needs_earlier_ones() {
    let mut h = History::default();
    let ids = ["a", "b~ug:X", "c~ug:X", "d"];
    for id in ids {
        insert(&mut h, make(id, None)).unwrap();
    }
    insert(&mut h, make("e", Some("d"))).unwrap();
    let applied = ids.map(str::to_owned).into_iter().collect();
    let rows = h.effective();
    let group = ["c~ug:X", "b~ug:X"].map(str::to_owned).to_vec();
    assert_eq!(grouped_targets(&rows, &applied, false), group);
    // An earlier row could belong to the group, or be the edit to undo.
    for (first, undo) in [(0, Some(group)), (1, None), (2, None), (3, None)] {
        assert_eq!(recent_targets(&rows[first..], &applied, false), undo);
        let redo = recent_targets(&rows[first..], &applied, true);
        assert_eq!(redo, Some(vec!["e".to_owned()]));
    }
    // An edit after the last undo leaves nothing to do again.
    assert_eq!(recent_targets(&rows[2..4], &applied, true), Some(vec![]));
    assert_eq!((undoable(&rows), undoable(&rows[3..])), (3, 0));
}
#[test]
fn denied_and_duplicated_retractions_do_not_suppress_content() {
    let key = DocumentKey::main("d");
    let mut a = Operation::new(&key, make("a", Some("d")));
    let b = Operation::new(&key, make("d", None));
    assert!(Retractions::resolve(&[&a, &b, &a]).suppressed.is_empty());
    a.denied_reason = Some("denied".into());
    assert!(Retractions::resolve(&[&a, &b]).suppressed.is_empty());
    assert_eq!(positional(&[]).len(), 0)
}

#[test]
fn auth_stamps_must_strictly_increase() {
    let mut h = History::default();
    let mut a = make("a", None);
    a.scope = "auth".into();
    insert(&mut h, a.clone()).unwrap();
    a.id = "b".into();
    assert!(insert(&mut h, a).is_err())
}

/// The names of the actions of a document and the time of each one.
fn at(id: &str, second: u32) -> Action {
    let mut action = make(id, None);
    action.timestamp_utc_ms = format!("2025-01-01T00:{:02}:{:02}.000Z", second / 60, second % 60);
    action
}

#[test]
fn a_late_edit_counts_only_the_operations_that_it_moves_first() {
    let key = DocumentKey::main("d");
    let mut h = History::default();
    let add = |h: &mut History, action: Action, limit: usize| -> anyhow::Result<()> {
        for row in h.plan(&key, vec![action], limit)?.rows {
            h.push(row)?
        }
        Ok(())
    };
    for n in 0..10 {
        add(&mut h, at(&format!("n{n}"), 100 + n), 0).unwrap();
    }
    let error = add(&mut h, at("early", 1), 9).unwrap_err();
    assert!(ph_wire::Fault::EXCESSIVE_RESHUFFLE.caused(&error));
    let text = error.to_string();
    assert!(text.contains("reorder 10 operations"), "{text}");
    assert!(text.contains("node.maxRewind"), "{text}");
    add(&mut h, at("early", 1), 10).unwrap();
    // The ten rows moved once already, so only "early" can move first now.
    add(&mut h, at("earlier", 0), 1).unwrap();
    assert_eq!(h.effective().len(), 12);

    // The first rows of a document stay where they are.
    let mut document = History::default();
    for (n, kind) in ["CREATE_DOCUMENT", "UPGRADE_DOCUMENT", "ADD_RELATIONSHIP"]
        .iter()
        .enumerate()
    {
        let mut action = at(&format!("d{n}"), 200 + n as u32);
        action.kind = (*kind).into();
        action.scope = "document".into();
        action.input = json!({"fromVersion": 0});
        add(&mut document, action, 0).unwrap();
    }
    let mut late = at("late", 200);
    late.scope = "document".into();
    late.id = "zz".into();
    add(&mut document, late, 1).unwrap();
}

/// One commit cannot take each long history. Its scope stays as it is, and the
/// others are written. The limit counts all scopes together.
#[test]
fn a_changed_decision_before_too_many_operations_stays_out_of_the_log() {
    let rows = |scope: &str, count: u32, text: usize| {
        let mut action = make(scope, None);
        action.scope = scope.into();
        action.input = json!("x".repeat(text));
        let first = Operation::new(&DocumentKey::main("d"), action);
        (0..count).map(move |index| Operation {
            index,
            ..first.clone()
        })
    };
    let left = |rows: Vec<Operation>, first: u32| {
        let mut changed: std::collections::BTreeMap<String, u32> = rows
            .iter()
            .map(|op| (op.action.scope.clone(), first))
            .collect();
        let left = ph_history::leave_too_long(&rows, &mut changed);
        assert!(left.iter().all(|scope| !changed.contains_key(scope)));
        (changed.into_keys().collect::<Vec<_>>(), left)
    };
    let names = |names: &[&str]| -> Vec<String> { names.iter().map(|&s| s.into()).collect() };
    // The first two rows of `global` do not count, because they stay.
    let global = |count| rows("global", count, 0);
    let few: Vec<_> = global(10_000).chain(rows("local", 4, 0)).collect();
    assert_eq!(left(few, 2), (names(&["global", "local"]), vec![]));
    let many: Vec<_> = global(10_003).chain(rows("local", 4, 0)).collect();
    assert_eq!(left(many, 2), (names(&["local"]), names(&["global"])));
    let both: Vec<_> = global(6_000).chain(rows("local", 6_000, 0)).collect();
    assert_eq!(left(both, 0), (names(&["global"]), names(&["local"])));
    // Four large operations have too many bytes.
    let mib = 1024 * 1024;
    let large: Vec<_> = rows("global", 4, mib)
        .chain(rows("local", 3, mib))
        .collect();
    assert_eq!(left(large, 0), (names(&["local"]), names(&["global"])));
}
