use super::*;
use crate::{Action, signing::Identity};

fn fixture() -> Page {
    serde_json::from_str(include_str!("../../tests/fixtures/typescript.json")).unwrap()
}

fn follower() -> (Replica, Model) {
    let model = Model::new(
        ledger::ID,
        ledger::VERSION,
        json!(ledger::Ledger::default()),
        |state, action| {
            ledger::reduce(state, &action.kind, &action.input).map_err(anyhow::Error::msg)
        },
    );
    let page = fixture();
    let first = &page.envelopes[0];
    let mut replica =
        Replica::follow("drive", &first.operations[0].context.document_id, &model).unwrap();
    replica.channel.clone_from(&first.channel_meta.id);
    (replica, model)
}

#[test]
fn manifest_matches_shared() {
    assert_eq!(
        manifest(1).unwrap()["revision"],
        "WU-Zcui0alE3Qay8VhERMPiWVC3UkZkDlZY-uoMsFps"
    );
}

#[test]
fn a_split_bootstrap_and_a_repeated_delivery_apply_once() -> Result<()> {
    let (r, mut model) = follower();
    let mut page1 = fixture();
    page1.has_more = true;
    page1.envelopes.truncate(1);
    page1.envelopes[0].operations.truncate(1);
    let partial = stage(&r, &mut model, page1)?;
    assert!(!partial.is_ready());
    assert_eq!(partial.received, 3);
    let mut page2 = fixture();
    page2.envelopes[0].operations.remove(0);
    let applied = stage(&partial, &mut model, page2)?;
    assert_eq!(applied.received, 6);
    assert_eq!(applied.acknowledged, 0);
    let mut replay = fixture();
    let row = &mut replay.envelopes[1].operations[0];
    row.operation.skip = 1;
    row.operation.index = 2;
    row.context.ordinal = 12;
    let repeated = stage(&applied, &mut model, replay)?;
    assert_eq!(repeated.received, 12);
    assert_eq!(repeated.journal.len(), 3);
    assert_eq!(repeated.state(&mut model)?["total"], 2);
    assert_eq!(repeated.pending(), 0);
    Ok(())
}

#[test]
fn a_bad_last_row_cannot_commit_a_good_prefix() {
    let (r, mut model) = follower();
    for defect in [
        "channel",
        "branch",
        "document",
        "scope",
        "model",
        "time",
        "operation",
        "signature",
        "failed",
        "denied",
        "unsigned",
    ] {
        let mut bad = fixture();
        let env = &mut bad.envelopes[1];
        let row = &mut env.operations[0];
        match defect {
            "channel" => env.channel_meta.id = "foreign".into(),
            "branch" => row.context.branch = "other".into(),
            "document" => row.context.document_id = "other".into(),
            "scope" => row.context.scope = "local".into(),
            "model" => row.context.document_type = "other".into(),
            "time" => row.operation.timestamp_utc_ms.clear(),
            "operation" => row.operation.id.clear(),
            "signature" => row.operation.action.input["points"] = 99.into(),
            "failed" => row.operation.error = Some("threw".into()),
            "denied" => row.operation.denied_reason = Some("denied".into()),
            "unsigned" => row.operation.action.context = None,
            _ => unreachable!(),
        }
        assert!(stage(&r, &mut model, bad).is_err(), "accepted {defect}");
        assert_eq!(r.received, 0);
        assert!(r.journal.is_empty());
    }
}

#[test]
fn a_valid_signature_cannot_enable_unsupported_document_semantics() -> Result<()> {
    let (r, mut model) = follower();
    let signer = Identity::ephemeral();
    for (index, path, replacement) in [
        (0, "/protocolVersions/signature", json!(1)),
        (0, "/protocolVersions/base-reducer", json!(2)),
        (0, "/signing/documentType", json!("other/type")),
        (0, "/signing/signature", json!("other")),
        (0, "/signing/nonce", json!("changed")),
        (1, "/toVersion", json!(2)),
        (1, "/initialState/document/hash/encoding", json!("hex")),
        (1, "/initialState/auth/grants", json!([{"id":"role"}])),
    ] {
        let mut page = fixture();
        let action = &mut page.envelopes[0].operations[index].operation.action;
        *action.input.pointer_mut(path).unwrap() = replacement;
        signer.sign(&r.document, action, "")?;
        signing::verify(&r.document, action)?;
        assert!(stage(&r, &mut model, page).is_err(), "accepted {path}");
        assert!(r.journal.is_empty());
    }
    Ok(())
}

#[test]
fn an_ack_cannot_pass_a_dead_letter_or_rewind() -> Result<()> {
    let (r, mut model) = follower();
    let mut r = stage(&r, &mut model, fixture())?;
    r.edit(
        &mut model,
        Action::new("SET_TITLE", json!({"title":"signed"})),
        &Identity::ephemeral(),
    )?;
    let mut page = fixture();
    page.ack_ordinal = 1;
    page.dead_letters.push(json!({"error":"job failed"}));
    assert!(stage(&r, &mut model, page).is_err());
    assert_eq!(r.pending(), 1);
    let mut too_high = fixture();
    too_high.ack_ordinal = 2;
    assert!(stage(&r, &mut model, too_high).is_err());
    let mut accepted = fixture();
    accepted.ack_ordinal = 1;
    let acked = stage(&r, &mut model, accepted)?;
    assert_eq!(acked.pending(), 0);
    assert!(stage(&acked, &mut model, fixture()).is_err());
    Ok(())
}

#[test]
fn two_signed_payloads_cannot_claim_one_operation() -> Result<()> {
    let (r, mut model) = follower();
    let r = stage(&r, &mut model, fixture())?;
    let mut page = fixture();
    let replacement = &mut page.envelopes[1].operations[0].operation.action;
    replacement.input["points"] = json!(17);
    Identity::ephemeral().sign(&r.document, replacement, "")?;
    let err = stage(&r, &mut model, page).unwrap_err();
    assert!(err.to_string().contains("conflicting duplicate"));
    assert_eq!(r.state(&mut model)?["total"], 2);
    Ok(())
}

#[test]
fn local_endpoint_does_not_follow_arbitrary_urls() {
    assert!(Peer::loopback("http://127.0.0.1:54232/graphql/r").is_ok());
    for bad in [
        "https://example.com/",
        "http://127.0.0.1:3400@example.com/",
        "http://192.0.2.1:3400",
    ] {
        assert!(Peer::loopback(bad).is_err());
    }
}
