use ph_policy::{
    AuthClock, Conditions, Decision, GROUP_DOCUMENT_TYPE, GroupReferences, Groups, MAX_AUTH_GRANTS,
    PolicyError, ReadGate, Refusal, Request, Subject, apply_auth, default_auth, domain_scopes,
    evaluate, evaluate_condition, grant_problem, is_document_creator, mentioned_group_ids,
    referenced_group_ids, resolve_snapshot_auth, unheld_scopes_read_on_state,
    validate_initial_grants, verify_duplicated_policy,
};
use serde_json::{Value, json};

const KIND: &str = "example/code-first";
const CREATOR: &str = "did:key:zDnaek4NEjQCkSHoRsvZhvPp3Y98GNP4NCV466idTA5FsFE5s";

fn creator_jwk() -> Value {
    json!({
        "kty":"EC", "crv":"P-256",
        "x":"I6Eu7Mj2B1QonxuEuXUKHKejOLStmiPBjIh1rBSz634",
        "y":"N22Ffdhg676Xgbc2tjuj6AmSQy-PDj_VcUk31TehTpE"
    })
}

fn user() -> Subject {
    Subject {
        address: Some("0xAlice".into()),
        key: Some(CREATOR.into()),
    }
}

fn grant(id: &str, principal: Value, can: &str, scope: &str) -> Value {
    json!({
        "id": id, "description": "", "effect":"allow",
        "principal":principal, "capability":{"can":can,"scope":scope}
    })
}

fn admin() -> Value {
    let mut grant = grant("admin", json!({"address":"0xALICE"}), "execute", "auth");
    grant["capability"]["operation"] = json!(["SET_GRANT"]);
    grant
}

fn auth(grants: Vec<Value>) -> Value {
    json!({"version":1, "grants":grants})
}

fn apply(policy: &Value, name: &str, input: Value) -> Result<Value, PolicyError> {
    apply_auth(
        "sample",
        KIND,
        &json!({}),
        policy,
        &json!({"type":name,"scope":"auth","input":input}),
    )
}

#[test]
fn grant_order_and_operation_lists_are_decisive() {
    let mut allow = grant("edit", json!({"address":"0xALICE"}), "execute", "global");
    allow["capability"]["operation"] = json!(["EDIT"]);
    let mut deny = grant("stop", json!({"anyone":true}), "execute", "*");
    deny["effect"] = json!("deny");
    let policy = auth(vec![deny.clone(), allow.clone()]);
    let check = |auth, request| evaluate(auth, &user(), request, None, None);
    assert!(check(&policy, Request::execute("global", "EDIT")).allowed());
    assert_eq!(
        check(&policy, Request::execute("global", "ADD")),
        Decision::Deny {
            refusal: Refusal::DeniedByGrant,
            grant_id: Some("stop".into()),
        }
    );
    let reversed = auth(vec![allow, deny]);
    assert_eq!(
        check(&reversed, Request::execute("global", "EDIT")).denied_reason(),
        Some("denied by grant")
    );
    assert!(check(&reversed, Request::read("global")).allowed());
    assert!(!check(&reversed, Request::read("local")).allowed());
    assert_eq!(
        evaluate(&auth(vec![]), &user(), Request::read("global"), None, None).denied_reason(),
        Some("no grant permits this operation")
    );
}

#[test]
fn creator_can_repair_unknown_versions_but_has_no_blanket_access() {
    let mut policy = json!({"version":2,"creator":CREATOR, "grants":[]});
    let repair = Request::execute("auth", "SET_GRANT");
    assert!(evaluate(&policy, &user(), repair, None, None).allowed());
    assert!(!evaluate(&policy, &Subject::default(), repair, None, None).allowed());
    assert_eq!(
        evaluate(
            &policy,
            &user(),
            Request::execute("global", "EDIT"),
            None,
            None
        )
        .denied_reason(),
        Some("auth policy version unsupported")
    );
    policy["version"] = json!(1);
    assert!(!evaluate(&policy, &user(), Request::read("global"), None, None).allowed());
    assert!(
        evaluate(
            &default_auth(),
            &Subject::default(),
            Request::read("global"),
            None,
            None
        )
        .allowed()
    );
}

#[test]
fn signed_initialization_matches_the_public_key_and_only_runs_once() {
    assert!(is_document_creator(&creator_jwk(), CREATOR));
    assert!(!is_document_creator(&json!({}), CREATOR));
    assert!(!is_document_creator(&creator_jwk(), "did:key:zbad"));
    let mut action = json!({"type":"INITIALIZE_AUTH","scope":"auth","input":auth(vec![])});
    assert!(matches!(
        apply_auth("sample", KIND, &creator_jwk(), &default_auth(), &action),
        Err(PolicyError::NotCreator(_))
    ));
    action["context"] = json!({"signer":{"app":{"key":CREATOR}}});
    let policy = apply_auth("sample", KIND, &creator_jwk(), &default_auth(), &action).unwrap();
    assert_eq!(policy["creator"], CREATOR);
    assert!(matches!(
        apply_auth("sample", KIND, &creator_jwk(), &policy, &action),
        Err(PolicyError::AlreadyInitialized(_))
    ));
    assert!(matches!(
        apply_auth(
            "sample",
            KIND,
            &json!({"kty":"unsupported"}),
            &default_auth(),
            &action
        ),
        Err(PolicyError::NotCreator(_))
    ));
}

#[test]
fn an_unsigned_header_requires_reachable_auth_administration() {
    let mut deny = grant("deny", json!({"anyone":true}), "execute", "auth");
    deny["effect"] = json!("deny");
    let mut conditional = admin();
    conditional["where"] = json!({"exists":{"attr":"subject.address"}});
    for grants in [
        vec![],
        vec![conditional],
        vec![admin(), deny.clone()],
        vec![grant("group", json!({"group":"admins"}), "execute", "auth")],
    ] {
        assert!(matches!(
            apply(&default_auth(), "INITIALIZE_AUTH", auth(grants)),
            Err(PolicyError::MissingAdmin)
        ));
    }
    let policy = apply(
        &default_auth(),
        "INITIALIZE_AUTH",
        auth(vec![deny, admin()]),
    )
    .unwrap();
    for (op, input) in [
        ("MOVE_GRANT", json!({"id":"deny","index":99})),
        ("MOVE_GRANT", json!({"id":"admin","index":-10})),
        ("REMOVE_GRANT", json!({"id":"admin"})),
        (
            "SET_GRANT",
            json!({"grant":grant("admin",json!({"anyone":true}),"read","auth")}),
        ),
    ] {
        let error = apply(&policy, op, input).unwrap_err();
        assert_eq!(error.name(), "AuthAdministrationLockoutError");
    }
    let next = apply(
        &policy,
        "SET_GRANT",
        json!({"grant":grant("open",json!({"anyone":true}),"read","*")}),
    )
    .unwrap();
    assert_eq!(next["grants"][2]["id"], "open");
    assert!(matches!(
        apply(&next, "REMOVE_GRANT", json!({"id":"missing"})),
        Err(PolicyError::GrantNotFound(_))
    ));
    assert!(matches!(
        apply(&next, "UNDO", json!({})),
        Err(PolicyError::ActionNotAllowed(_))
    ));
    assert!(matches!(
        apply(&next, "REDO", json!({})),
        Err(PolicyError::ActionNotAllowed(_))
    ));
}

#[test]
fn updates_do_not_exceed_cap_or_introduce_group_cycles() {
    let full = auth(
        (0..MAX_AUTH_GRANTS)
            .map(|i| grant(&i.to_string(), json!({"anyone":true}), "execute", "*"))
            .collect(),
    );
    let mut addition = grant("new", json!({"group":"other"}), "execute", "global");
    assert!(matches!(
        apply(&full, "SET_GRANT", json!({"grant":addition})),
        Err(PolicyError::InvalidGrant(..))
    ));
    addition["id"] = json!("5");
    let next = apply(&full, "SET_GRANT", json!({"grant":addition})).unwrap();
    assert_eq!(next["grants"][5], addition);
    assert_eq!(next["grants"].as_array().unwrap().len(), MAX_AUTH_GRANTS);
    assert!(matches!(
        validate_initial_grants(&[addition], GROUP_DOCUMENT_TYPE, Some(CREATOR)),
        Err(PolicyError::GroupPrincipalNotAllowed(_))
    ));
}

#[test]
fn snapshots_cannot_replace_an_existing_policy() {
    let policy = auth(vec![admin()]);
    let other = auth(vec![
        admin(),
        grant("read", json!({"anyone":true}), "read", "*"),
    ]);
    let resolve = |existing: &Value, incoming: &Value| {
        resolve_snapshot_auth("sample", KIND, existing, incoming)
    };
    assert_eq!(resolve(&default_auth(), &policy).unwrap(), policy);
    assert_eq!(resolve(&policy, &default_auth()).unwrap(), policy);
    assert_eq!(resolve(&policy, &policy).unwrap(), policy);
    assert!(matches!(
        resolve(&policy, &other),
        Err(PolicyError::NotPreserved(_))
    ));
    assert!(matches!(
        resolve(&default_auth(), &auth(vec![])),
        Err(PolicyError::MissingAdmin)
    ));
    assert!(verify_duplicated_policy("sample", &policy, &other).is_ok());
    assert!(verify_duplicated_policy("sample", &policy, &default_auth()).is_err());
    let mut conditional = grant("condition", json!({"anyone":true}), "read", "global");
    conditional["where"] = json!({"gt":[{"attr":"doc.global.count"},{"lit":1}]});
    let stored = auth(vec![admin(), conditional]);
    let mut roundtrip = stored.clone();
    roundtrip["grants"][1]["where"]["gt"][1]["lit"] = json!(1.0);
    assert_eq!(resolve(&stored, &roundtrip).unwrap(), stored);
    roundtrip["grants"][1]["where"]["gt"][1]["lit"] = json!(2);
    assert!(resolve(&stored, &roundtrip).is_err());
}

#[test]
fn paths_distinguish_unresolved_values_from_invalid_operands() {
    let scope = json!({"owner":"0xAlice","lookup":{"total":2,"empty":null},"values":[1,2]});
    let input = json!({"amount":1});
    let context = Conditions {
        scope_state: &scope,
        action_input: Some(&input),
    };
    let test = |condition| {
        evaluate_condition(
            &condition,
            &user(),
            Request::execute("global", "ADD"),
            context,
        )
    };
    assert!(test(json!({"and":[
        {"eq":[{"attr":"doc.global.owner"},{"attr":"subject.address"}]},
        {"gt":[{"attr":"doc.global.lookup.total"},{"attr":"action.input.amount"}]},
        {"exists":{"attr":"doc.global.lookup.empty"}},
        {"notIn":[{"lit":"x"},[{"attr":"unknown"}]]},
        {"gt":[{"lit":"𐀀"},{"lit":"\u{e000}"}]}
    ]})));
    for path in [
        "doc.local.owner",
        "doc.global.constructor",
        "doc.global.values.0",
        "missing",
    ] {
        assert!(test(json!({"not":{"exists":{"attr":path}}})));
        assert!(!test(json!({"ne":[{"attr":path},{"lit":null}]})));
    }
    for invalid in [
        json!({"exists":null}),
        json!({"exists":{"unknown":"x"}}),
        json!({"or":[{"and":[]},{"unexpected":[]}]}),
    ] {
        assert!(!test(json!({"not":invalid})));
    }
}

#[test]
fn shape_validation_limits_depth_count_and_cross_scope_reads() {
    let mut value = grant("limits", json!({"anyone":true}), "read", "global");
    let mut condition = json!({"exists":{"attr":"subject.key"}});
    for _ in 1..10 {
        condition = json!({"not":condition});
    }
    value["where"] = condition.clone();
    assert_eq!(grant_problem(&value), None);
    value["where"] = json!({"not":condition});
    assert_eq!(
        grant_problem(&value).as_deref(),
        Some("condition exceeds depth 10")
    );
    let node = json!({"in":[{"lit":1},vec![json!({"lit":1});99]]});
    value["where"] = node;
    assert_eq!(
        grant_problem(&value).as_deref(),
        Some("condition exceeds 100 nodes")
    );
    value["where"] = json!({"exists":{"attr":"doc.local.secret"}});
    assert!(grant_problem(&value).unwrap().contains("scope \"local\""));
    value["where"] = json!({"exists":{"lit":-0.0}});
    assert_eq!(
        grant_problem(&value).as_deref(),
        Some("lit must not be negative zero")
    );
}

#[test]
fn read_gate_filters_views_and_rechecks_membership() {
    let member = grant("member", json!({"group":"team"}), "read", "global");
    let state = json!({"document":{"name":"sample"},"auth":auth(vec![member]),
        "global":{"count":42},"local":{"draft":true},"private":{}});
    let caller = user();
    let groups = Groups::from([("team".into(), json!({"members":["0xALICE"]}))]);
    let mut gate = ReadGate::new(&caller);
    assert!(gate.filter(&state).is_none());
    gate.groups = Some(&groups);
    let view = gate.filter(&state).unwrap();
    assert_eq!(view["global"]["count"], 42);
    assert_eq!(view["auth"], state["auth"]);
    assert_eq!(view["document"], state["document"]);
    assert!(view.get("local").is_none() && view.get("private").is_none());
    let after = Groups::from([("team".into(), json!({"members":[]}))]);
    gate.groups = Some(&after);
    assert!(gate.filter(&state).is_none());
    gate.withhold_uninitialized = true;
    assert!(
        gate.filter(&json!({"global":{},"auth":default_auth()}))
            .is_none()
    );
    assert_eq!(
        domain_scopes(&state).collect::<Vec<_>>(),
        vec!["global", "local", "private"]
    );
}

#[test]
fn missing_scope_data_is_hydrated_before_state_dependent_reads() {
    let mut allow = grant("owner", json!({"anyone":true}), "read", "global");
    allow["where"] = json!({"not":{"exists":{"attr":"doc.global.private"}}});
    let mut narrowed = json!({"auth":auth(vec![allow]),"document":{}});
    let caller = user();
    let gate = ReadGate::new(&caller);
    assert_eq!(unheld_scopes_read_on_state(&narrowed), vec!["global"]);
    assert!(!gate.visible(&narrowed));
    narrowed["global"] = json!({"private":true});
    assert!(!gate.visible(&narrowed));
    narrowed["global"] = json!({});
    assert!(gate.visible(&narrowed));
}

#[test]
fn group_reference_history_only_exposes_global_to_the_document_audience() {
    let member = grant("team", json!({"group":"group-1"}), "read", "global");
    let input =
        json!({"type":"INITIALIZE_AUTH","scope":"auth","input":{"grants":[member,null,member]}});
    assert_eq!(mentioned_group_ids(&input), vec!["group-1"]);
    assert_eq!(referenced_group_ids(&auth(vec![member])), vec!["group-1"]);
    let mut references = GroupReferences::default();
    for id in ["c", "b", "c"] {
        references.observe(id, &input);
    }
    references.observe(
        "c",
        &json!({"type":"REMOVE_GRANT","scope":"auth","input":{"id":"team"}}),
    );
    assert_eq!(
        references.referencers("group-1").collect::<Vec<_>>(),
        vec!["b", "c"]
    );
    let group = json!({"auth":auth(vec![]),"global":{"members":["bob"]},"local":{"secret":1}});
    let public = json!({"auth":auth(vec![grant("read",json!({"anyone":true}),"read","global")])});
    let caller = user();
    let groups = Groups::new();
    let mut gate = ReadGate::new(&caller);
    gate.groups = Some(&groups);
    let view = gate
        .filter_group(&group, "group-1", &references, |id| {
            (id == "c").then_some((KIND, &public))
        })
        .unwrap();
    assert_eq!(view["global"], group["global"]);
    assert!(view.get("local").is_none());
    assert!(!references.serves_roster("group-1", &gate, |_| Some((GROUP_DOCUMENT_TYPE, &public))));
    assert!(!references.serves_roster("group-1", &gate, |_| Some((KIND, &group))));
    for i in 0..MAX_AUTH_GRANTS {
        references.observe(&format!("a{i:03}"), &input);
    }
    assert!(!references.serves_roster("group-1", &gate, |id| {
        (id == "c").then_some((KIND, &public))
    }));
}

#[test]
fn logical_auth_clock_follows_clock_rollback_and_orders_bursts() {
    let mut clock = AuthClock::default();
    assert_eq!(
        [1000, 1000, 1001, 1002, 2000, 900, 900].map(|t| clock.next(t)),
        [1000, 1001, 1002, 1003, 2000, 900, 901]
    );
}
