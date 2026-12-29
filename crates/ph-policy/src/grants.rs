use crate::condition::{evaluate_condition, validate_condition};
use crate::{
    Conditions, Decision, GROUP_DOCUMENT_TYPE, Groups, PolicyError, Refusal, Request, Subject,
};
use serde_json::{Map, Value};
use std::{
    cell::{OnceCell, RefCell},
    collections::{BTreeMap, BTreeSet},
};

pub const MAX_AUTH_GRANTS: usize = 100;
pub const MAX_CAPABILITY_OPERATIONS: usize = 100;

fn unexpected<'a>(object: &'a Map<String, Value>, allowed: &[&str]) -> Option<&'a str> {
    object
        .keys()
        .map(String::as_str)
        .filter(|s| !allowed.contains(s))
        .min_by(|left, right| left.encode_utf16().cmp(right.encode_utf16()))
}

fn nonempty(v: &Value) -> bool {
    v.as_str().is_some_and(|s| !s.is_empty())
}

fn capability_problem(cap: &Value) -> Result<(), String> {
    let cap = cap.as_object().ok_or("capability must be an object")?;
    let allowed: &[&str] = match cap.get("can").and_then(Value::as_str) {
        Some("execute") => &["can", "scope", "operation"],
        Some("read") => &["can", "scope"],
        _ => return Err("capability.can must be read or execute".into()),
    };
    if let Some(key) = unexpected(cap, allowed) {
        return Err(format!("unknown capability key \"{key}\""));
    }
    if let Some(scope) = cap.get("scope")
        && !nonempty(scope)
    {
        return Err("capability.scope must be a non-empty string".into());
    }
    if let Some(ops) = cap.get("operation") {
        let ops = ops
            .as_array()
            .ok_or("capability.operation must be an array")?;
        if ops.len() > MAX_CAPABILITY_OPERATIONS {
            return Err(format!(
                "capability.operation exceeds {MAX_CAPABILITY_OPERATIONS} entries"
            ));
        }
        if !ops.iter().all(nonempty) {
            return Err("capability.operation entries must be non-empty strings".into());
        }
    }
    Ok(())
}

fn check_grant(grant: &Value) -> Result<(), String> {
    let object = grant.as_object().ok_or("grant must be an object")?;
    if let Some(key) = unexpected(
        object,
        &[
            "id",
            "description",
            "effect",
            "principal",
            "capability",
            "where",
        ],
    ) {
        return Err(format!("unknown grant key \"{key}\""));
    }
    if !nonempty(&grant["id"]) {
        return Err("id must be a non-empty string".into());
    }
    if !grant["description"].is_string() {
        return Err("description must be a string".into());
    }
    if !matches!(grant["effect"].as_str(), Some("allow" | "deny")) {
        return Err("effect must be allow or deny".into());
    }
    capability_problem(&grant["capability"])?;
    let scope = grant["capability"]["scope"].as_str();
    let principal = grant["principal"]
        .as_object()
        .ok_or("principal must be an object")?;
    if principal.len() != 1
        || unexpected(principal, &["anyone", "address", "group", "match"]).is_some()
    {
        return Err("principal must have exactly one of anyone, address, group, or match".into());
    }
    let (kind, value) = principal.iter().next().unwrap();
    match kind.as_str() {
        "anyone" if *value != true => return Err("anyone must be true".into()),
        "address" | "group" if !nonempty(value) => {
            return Err(format!("{kind} must be a non-empty string"));
        }
        "match" => validate_condition(value, scope)?,
        _ => {}
    }
    if let Some(condition) = object.get("where") {
        validate_condition(condition, scope)?;
    }
    Ok(())
}

pub fn grant_problem(grant: &Value) -> Option<String> {
    check_grant(grant).err()
}

pub fn validate_grant(grant: &Value, document_type: &str) -> Result<(), PolicyError> {
    let id = grant["id"].as_str().unwrap_or_default();
    check_grant(grant).map_err(|problem| PolicyError::InvalidGrant(id.into(), problem))?;
    if document_type == GROUP_DOCUMENT_TYPE && grant["principal"].get("group").is_some() {
        return Err(PolicyError::GroupPrincipalNotAllowed(id.into()));
    }
    Ok(())
}

pub fn validate_initial_grants(
    grants: &[Value],
    document_type: &str,
    creator: Option<&str>,
) -> Result<(), PolicyError> {
    if grants.len() > MAX_AUTH_GRANTS {
        return Err(PolicyError::grant_limit(""));
    }
    for grant in grants {
        validate_grant(grant, document_type)?;
    }
    if creator.is_none() && !can_administer(grants) {
        return Err(PolicyError::MissingAdmin);
    }
    Ok(())
}

fn covers(grant: &Value, request: Request<'_>) -> bool {
    let capability = &grant["capability"];
    if let Some(scope) = capability.get("scope")
        && scope != "*"
        && scope != request.scope()
    {
        return false;
    }
    match request {
        Request::Read { .. } => {
            capability["can"] == "read"
                || (capability["can"] == "execute" && grant["effect"] == "allow")
        }
        Request::Execute { operation, .. } => {
            capability["can"] == "execute"
                && capability.get("operation").is_none_or(|ops| {
                    ops.as_array()
                        .is_some_and(|a| a.iter().any(|op| op == operation))
                })
        }
    }
}

pub(crate) fn can_administer(grants: &[Value]) -> bool {
    let mut denied = BTreeSet::new();
    for grant in grants.iter().rev() {
        if grant.get("where").is_some() || !covers(grant, Request::execute("auth", "SET_GRANT")) {
            continue;
        }
        let allow = grant["effect"] == "allow";
        let principal = &grant["principal"];
        if principal["anyone"] == true {
            return allow;
        }
        if let Some(address) = principal["address"].as_str()
            && denied.insert(address.to_lowercase())
            && allow
        {
            return true;
        }
    }
    false
}

/// Whether the creator is the only one who can surely change this policy. The
/// creator of a document never changes, so losing this key loses the document.
/// `address` is an account that ends together with the key.
pub fn managed_only_by(auth: &Value, key: &str, address: &str) -> bool {
    let protected = auth["version"].as_f64().is_some_and(|v| v != 0.0);
    let grants = auth["grants"].as_array().map_or(&[][..], Vec::as_slice);
    let others = grants.iter().filter(|grant| {
        let grantee = grant["principal"]["address"].as_str();
        !grantee.is_some_and(|a| a.eq_ignore_ascii_case(address))
    });
    let others: Vec<_> = others.cloned().collect();
    protected && auth["creator"] == key && !can_administer(&others)
}

/// One subject and one policy, for many requests. It finds out once what does
/// not depend on the request, such as the membership in a large group.
pub struct Evaluator<'a> {
    auth: &'a Value,
    subject: &'a Subject,
    groups: Option<&'a Groups>,
    address: OnceCell<Option<String>>,
    member: RefCell<BTreeMap<&'a str, bool>>,
}
impl<'a> Evaluator<'a> {
    pub fn new(auth: &'a Value, subject: &'a Subject, groups: Option<&'a Groups>) -> Self {
        Self {
            auth,
            subject,
            groups,
            address: OnceCell::new(),
            member: RefCell::default(),
        }
    }
    fn is_member(&self, id: &'a str, address: &str) -> bool {
        let look = || {
            let group = self.groups.and_then(|groups| groups.get(id));
            let members = group.and_then(|group| group["members"].as_array());
            let mut members = members.into_iter().flatten().filter_map(Value::as_str);
            members.any(|member| member.to_lowercase() == address)
        };
        *self.member.borrow_mut().entry(id).or_insert_with(look)
    }
    fn matches(
        &self,
        principal: &'a Value,
        request: Request<'_>,
        conditions: Option<Conditions<'_>>,
    ) -> bool {
        if principal["anyone"] == true {
            return true;
        }
        if let Some(condition) = principal.get("match") {
            return conditions
                .is_some_and(|ctx| evaluate_condition(condition, self.subject, request, ctx));
        }
        let lower = || self.subject.address.as_deref().map(str::to_lowercase);
        let Some(address) = self.address.get_or_init(lower) else {
            return false;
        };
        if let Some(grantee) = principal["address"].as_str() {
            return grantee.to_lowercase() == *address;
        }
        principal["group"]
            .as_str()
            .is_some_and(|id| self.is_member(id, address))
    }
    pub fn evaluate(&self, request: Request<'_>, conditions: Option<Conditions<'_>>) -> Decision {
        let (auth, subject) = (self.auth, self.subject);
        let absent = auth.is_null() || auth.as_object().is_some_and(Map::is_empty);
        if absent || auth["version"].as_f64() == Some(0.0) {
            return Decision::Allow;
        }
        if matches!(request, Request::Execute { scope: "auth", .. })
            && subject
                .key
                .as_ref()
                .is_some_and(|key| !key.is_empty() && auth["creator"] == *key)
        {
            return Decision::Allow;
        }
        if auth["version"].as_f64() != Some(1.0) {
            return Decision::Deny {
                refusal: Refusal::VersionUnsupported,
                grant_id: None,
            };
        }
        let no_grant = Decision::Deny {
            refusal: Refusal::NoApplicableGrant,
            grant_id: None,
        };
        let Some(grants) = auth["grants"].as_array() else {
            return no_grant;
        };
        if grants.len() > MAX_AUTH_GRANTS {
            return no_grant;
        }
        for grant in grants.iter().rev() {
            if !covers(grant, request) {
                continue;
            }
            if let Some(condition) = grant.get("where")
                && !conditions
                    .is_some_and(|ctx| evaluate_condition(condition, subject, request, ctx))
            {
                continue;
            }
            if !self.matches(&grant["principal"], request, conditions) {
                continue;
            }
            return if grant["effect"] == "allow" {
                if check_grant(grant).is_err() {
                    return no_grant;
                }
                Decision::Allow
            } else {
                Decision::Deny {
                    refusal: Refusal::DeniedByGrant,
                    grant_id: grant["id"].as_str().map(str::to_owned),
                }
            };
        }
        no_grant
    }
}

pub fn evaluate(
    auth: &Value,
    subject: &Subject,
    request: Request<'_>,
    groups: Option<&Groups>,
    conditions: Option<Conditions<'_>>,
) -> Decision {
    Evaluator::new(auth, subject, groups).evaluate(request, conditions)
}

fn group_ids<'a>(grants: impl IntoIterator<Item = &'a Value>) -> Vec<String> {
    let mut seen = BTreeSet::new();
    grants
        .into_iter()
        .filter_map(|g| g["principal"]["group"].as_str())
        .filter(|id| !id.is_empty() && seen.insert(*id))
        .map(str::to_owned)
        .collect()
}

pub fn referenced_group_ids(auth: &Value) -> Vec<String> {
    group_ids(auth["grants"].as_array().into_iter().flatten())
}

pub fn mentioned_group_ids(action: &Value) -> Vec<String> {
    match action["type"].as_str() {
        Some("INITIALIZE_AUTH") => referenced_group_ids(&action["input"]),
        Some("SET_GRANT") => group_ids([&action["input"]["grant"]]),
        _ => vec![],
    }
}
