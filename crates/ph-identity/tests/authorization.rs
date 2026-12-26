use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy as Policy, Claims, PermissionLevel as Level,
};
use std::net::{IpAddr, Ipv4Addr};

fn permissions(protected: bool) -> Authorization {
    Authorization::new(Policy::DocumentPermissions, ["ROOT".into()], protected)
}

#[test]
fn administrator_and_open_modes_override_document_rows() {
    for mode in [Policy::Open, Policy::AdminOnly] {
        let mut access = Authorization::new(mode, ["ADMIN".into()], true);
        access.initialize("a", "owner", Some(false));
        access.grant("a", "reader", Level::Admin);
        for user in [None, Some("owner"), Some("reader"), Some("aDmIn")] {
            let allowed = mode == Policy::Open || user == Some("aDmIn");
            assert_eq!(access.can_create(user), allowed);
            assert_eq!(access.can_read("a", user), allowed);
            assert_eq!(access.can_write("a", user), allowed);
            assert_eq!(access.can_manage("a", user), allowed);
            assert_eq!(access.can_mutate("a", "PURGE_DOCUMENT", user), allowed);
        }
    }
}

#[test]
fn stored_administrators_count_only_with_document_permissions() {
    for mode in [Policy::Open, Policy::AdminOnly, Policy::DocumentPermissions] {
        let counts = mode == Policy::DocumentPermissions;
        let mut access = Authorization::new(mode, [], false);
        access.grant("a", "reader", Level::Write);
        assert!(!access.has_document_administrator());
        access.grant("a", "reader", Level::Admin);
        assert_eq!(access.has_document_administrator(), counts);
        let mut access = Authorization::new(mode, [], false);
        access.set_owner("a", "owner");
        assert_eq!(access.has_document_administrator(), counts);
    }
}

#[test]
fn hierarchy_walk_handles_cycles_multiple_parents_and_grant_revocation() {
    let mut access = permissions(false);
    access.set_parents("child", ["public".into(), "restricted".into()]);
    access.set_parents("public", ["child".into()]);
    access.set_parents("restricted", ["parent".into()]);
    access.set_protected("parent", true);
    access.set_owner("child", "owner");
    assert!(access.can_read("child", Some("root")));
    assert!(!access.can_read("child", None));
    assert!(access.can_manage("child", Some("OWNER")));
    access.grant("parent", "reader", Level::Read);
    assert!(access.can_read("child", Some("READER")));
    assert!(!access.can_write("child", Some("reader")));
    access.grant("restricted", "reader", Level::Admin);
    assert!(access.can_write("child", Some("reader")));
    assert!(!access.can_manage("child", Some("reader")));
    assert!(!access.can_mutate("child", "PURGE_DOCUMENT", Some("reader")));
    access.revoke("restricted", "READER");
    access.revoke("parent", "reader");
    assert!(!access.can_read("child", Some("reader")));
    access.remove_document("restricted");
    assert!(access.can_read("child", None));
    assert!(access.can_write("child", None));
    assert!(!access.can_create(None));
    assert!(!access.can_manage("child", None));
    assert!(access.can_create(Some("writer")));
    let restored: Authorization =
        serde_json::from_value(serde_json::to_value(&access).unwrap()).unwrap();
    assert_eq!(restored, access);
}

#[test]
fn operation_grants_restrict_even_writers_and_never_authorize_purge() {
    let mut access = permissions(true);
    access.initialize("doc", "owner", None);
    access.grant("doc", "writer", Level::Write);
    access.grant("doc", "admin", Level::Admin);
    access.grant_operation("doc", "PUBLISH", "approver");
    assert!(!access.can_mutate("doc", "PUBLISH", Some("writer")));
    assert!(!access.can_mutate("doc", "PUBLISH", None));
    assert!(access.can_mutate("doc", "PUBLISH", Some("APPROVER")));
    assert!(access.can_mutate("doc", "PUBLISH", Some("admin")));
    assert!(access.can_mutate("doc", "PUBLISH", Some("owner")));
    assert!(access.can_mutate("doc", "EDIT", Some("writer")));
    assert!(!access.can_mutate("doc", "EDIT", Some("approver")));
    access.revoke_operation("doc", "PUBLISH", "APPROVER");
    assert!(access.can_mutate("doc", "PUBLISH", Some("writer")));
    access.grant_operation("doc", "PURGE_DOCUMENT", "approver");
    assert!(!access.can_mutate("doc", "PURGE_DOCUMENT", Some("approver")));
    assert!(access.can_mutate("doc", "PURGE_DOCUMENT", Some("admin")));
    assert!(!access.can_read("unknown", None));
}

#[test]
fn only_a_grant_opens_an_id_that_is_no_document() {
    let mut access = permissions(false);
    let granted =
        |access: &Authorization, user: &str, level| access.granted("flow", Some(user), level);
    // Without protection, everyone reads the documents. This is none.
    assert!(access.can_write("flow", Some("ada")));
    assert!(!granted(&access, "ada", Level::Read));
    assert!(granted(&access, "root", Level::Admin));
    assert!(!access.granted("flow", None, Level::Read));

    assert!(access.granted_anything(Some("root")));
    assert!(!access.granted_anything(Some("ada")) && !access.granted_anything(None));
    access.grant("flow", "ada", Level::Read);
    assert!(access.granted_anything(Some("ADA")));
    access.grant("flow", "bob", Level::Write);
    assert!(granted(&access, "ADA", Level::Read));
    assert!(!granted(&access, "ada", Level::Write));
    let start = |access: &Authorization, user: &str| {
        access.granted_operation("flow", "EXECUTE_WORKFLOW", Some(user))
    };
    assert!(!start(&access, "ada") && start(&access, "bob"));
    access.grant_operation("flow", "EXECUTE_WORKFLOW", "ada");
    assert!(start(&access, "ada") && !start(&access, "bob"));
    assert!(start(&access, "root") && !start(&access, "eve"));

    // Everyone who creates a document chooses its ID and owns it.
    access.initialize("taken", "eve", None);
    access.grant("taken", "ada", Level::Admin);
    for user in ["eve", "ada"] {
        assert!(access.can_manage("taken", Some(user)));
        assert!(!access.granted("taken", Some(user), Level::Read));
    }
    assert!(access.granted("taken", Some("root"), Level::Read));
}

#[test]
fn local_owner_claim_refuses_public_binds_and_persists_the_first_verified_user() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owner.json");
    let mut host = Authorization::new(Policy::AdminOnly, [], true);
    let account = |address: &str| Claims {
        address: address.to_owned(),
        app_key: AppKey::generate().did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    let first = account("ALICE");
    let next = account("bob");
    let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
    assert!(
        host.claim_local_owner(&path, IpAddr::V4(Ipv4Addr::UNSPECIFIED), &first)
            .is_err()
    );
    assert!(host.claim_local_owner(&path, loopback, &first).unwrap());
    assert!(!host.claim_local_owner(&path, loopback, &next).unwrap());
    let mut restarted = Authorization::new(Policy::AdminOnly, [], true);
    assert!(!restarted.claim_local_owner(&path, loopback, &next).unwrap());
    assert!(restarted.can_create(Some("alice")));
    assert!(!restarted.can_create(Some("bob")));
    let mut explicit = permissions(true);
    assert!(!explicit.claim_local_owner(&path, loopback, &first).unwrap());
    assert!(!explicit.is_supreme_admin(Some("alice")));
}
