# Code-first document policy

`ph-policy` implements the Powerhouse auth scope and read gate in portable Rust. All inputs are explicit. Replay supplies the verified signer, the target scope's state immediately before the operation, and each referenced group's membership at that position. Serving a view uses the latest committed state, including any intervening revocations.

## Make a decision

```rust
use ph_policy::{Conditions, Request, Subject, evaluate};
use serde_json::json;

let auth = json!({
    "version": 1,
    "grants": [{
        "id": "edit-own", "description": "Owners edit their cards", "effect": "allow",
        "principal": {"match": {"eq": [
            {"attr": "doc.global.owner"}, {"attr": "subject.address"}
        ]}},
        "capability": {"can": "execute", "scope": "global", "operation": ["EDIT"]}
    }]
});
let subject = Subject { address: Some("alice".into()), key: None };
let state = json!({"owner": "alice"});
let input = json!({"title": "Review"});
let context = Conditions { scope_state: &state, action_input: Some(&input) };
assert!(evaluate(&auth, &subject, Request::execute("global", "EDIT"), None, Some(context)).allowed());
assert!(!evaluate(&auth, &subject, Request::execute("global", "DELETE"), None, Some(context)).allowed());
```

An uninitialized scope has version 0. A v1 policy denies by default. The last matching grant decides. An execute allow also confers a read on that scope, irrespective of the permitted operation list. An execute deny only withholds writes. The creator key can always administer the auth scope, even after a policy upgrade.

`None` disables group or condition matching for the corresponding argument. Supply a condition context with no action input on reads. Address and group matching ignore case. Comparisons in conditions use exact scalar values, and strings order by Unicode code point. Missing paths make comparisons false. Malformed operands invalidate the entire condition, even under `not`.

## Store policy changes

- Call `apply_auth` only after action verification, signer authorization, deletion checks and permission evaluation. Preserve a failed grant edit as a reducer error, separately from `Decision::denied_reason`.
- Use the header's public JWK when initializing a signed document. With no creator, a reachable grant must keep `SET_GRANT` available on `auth`. Moving a deny after the final administration grant can lock a policy just as removing it can.
- `AuthClock::next` orders local bursts and follows a clock rollback. `ph_wire::Action::scoped` has the clock of the process and uses it for each `auth` action, so do not make a second one. The Reactor must separately compare each incoming auth timestamp with the stored stream head and its preceding batch entry.
- `resolve_snapshot_auth` protects the complete existing policy during state replacement. `verify_duplicated_policy` verifies the source's version and creator binding when copying.

## Serve projections

After host admission, use `ReadGate::filter` before returning a snapshot, event or sync scope. It withholds an entire document when no domain scope is readable. Holders receive the auth and document metadata needed to replay what they can read. Set `withhold_uninitialized` for a closed-by-default host. Hydrate the scopes returned by `unheld_scopes_read_on_state` before deciding from a narrowed snapshot.

Build `GroupReferences` from accepted auth-stream inputs, including operations recorded as denied or failed. Fold group membership on `main`. A non-group document can publish its referenced group's global roster to its own audience. `ReadGate::filter_group` bounds this lookup to the first 100 sorted referencers and keeps the group's other scopes under their own policy.

## Verify portability

Run `cargo test -p ph-policy` and `cargo check -p ph-policy --target wasm32-unknown-unknown`. With the workspace's pinned Node dependencies, `node interop/policy-contract.mjs` checks the same inputs against the TypeScript evaluator, grant validator and auth reducer. The reference is `packages/shared/document-model/auth.ts` and `auth-v1.ts` at Powerhouse revision `9d50bea2271f1350df2ad9ae87afeef76e9be629`.
