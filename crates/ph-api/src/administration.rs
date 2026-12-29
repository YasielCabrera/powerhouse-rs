//! Switchboard permissions are separate from each model's replicated
//! authorization scope. No grant here can override a signed scope denial.
use crate::{FieldRequest, RequestContext, Subgraph, Value, async_trait, json};
use anyhow::{Context, Result, bail, ensure};
use ph_identity::{Authorization, DocumentPermissions, GrantRecord, PermissionLevel};
use ph_reactor::DocumentKey;
use ph_wire::Fault;

pub struct SystemGraph;
#[async_trait]
impl Subgraph for SystemGraph {
    fn name(&self) -> &str {
        "system"
    }
    fn sdl(&self) -> &str {
        include_str!("../schema/system.graphql")
    }
    async fn resolve(&self, ctx: &RequestContext, _: FieldRequest) -> Result<Value> {
        ctx.valid()?;
        Ok(
            json!({"version":env!("CARGO_PKG_VERSION"), "gitHash":option_env!("PH_GIT_HASH").unwrap_or("unknown"),
            "gitUrl":option_env!("PH_GIT_URL")}),
        )
    }
}

pub struct AuthGraph;

fn grant(id: &str, user: &str, record: Option<&GrantRecord>) -> Value {
    // Imported policy snapshots from before grant journaling have no actor or date.
    let unknown = "1970-01-01T00:00:00.000Z";
    json!({"documentId":id, "userAddress":user,
        "grantedBy":record.map_or("system",|r|r.granted_by.as_str()),
        "createdAt":record.map_or(unknown,|r|r.created_at.as_str()),
        "updatedAt":record.map_or(unknown,|r|r.updated_at.as_str())})
}

fn document(id: &str, data: &DocumentPermissions, user: &str, level: PermissionLevel) -> Value {
    let mut entry = grant(id, user, data.records.get(user));
    entry["permission"] = json!(level);
    entry
}
fn operation(id: &str, data: &DocumentPermissions, op: &str, user: &str) -> Value {
    let mut entry = grant(
        id,
        user,
        data.operation_records.get(op).and_then(|r| r.get(user)),
    );
    entry["operationType"] = json!(op);
    entry
}
fn protection(id: &str, policy: &Authorization) -> Value {
    json!({"documentId":id,"protected":policy.protected(id), "ownerAddress":policy.permissions(id).and_then(|r|r.owner.as_ref())})
}
fn required<'a>(args: &'a Value, key: &str) -> Result<&'a str> {
    let value = args[key]
        .as_str()
        .context(Fault::BAD_USER_INPUT.because("missing field"))?;
    ph_wire::validate_name(value)?;
    Ok(value)
}

/// The most accounts with a grant for one document, the most operations with
/// grants of their own, and the most accounts of one operation. All of them stay
/// in the memory. A longer list of an earlier version stays as it is.
const MAX_GRANTS: usize = 1000;
/// Refuse one more entry in a full list. An entry that is there can change.
fn has_room(known: bool, count: usize, what: &str) -> Result<()> {
    ensure!(
        known || count < MAX_GRANTS,
        Fault::BAD_USER_INPUT.because(format!(
            "{what}. The limit is {MAX_GRANTS}. Revoke one first"
        ))
    );
    Ok(())
}

fn change(
    policy: &mut Authorization,
    actor: &str,
    id: &str,
    field: &str,
    args: &Value,
) -> Result<Value> {
    let now = ph_wire::timestamp();
    let user = || required(args, "userAddress").map(str::to_ascii_lowercase);
    let op = || required(args, "operationType");
    Ok(match field {
        "setDocumentProtection" => {
            policy.set_protected(
                id,
                args["protected"].as_bool().context(Fault::BAD_USER_INPUT)?,
            );
            protection(id, policy)
        }
        "transferDocumentOwnership" => {
            let owner = required(args, "newOwnerAddress")?;
            if let Some(old) = policy.permissions(id).and_then(|r| r.owner.clone()) {
                policy.revoke(id, &old);
            }
            policy.set_owner(id, owner);
            policy.grant_by(id, owner, PermissionLevel::Admin, actor, &now);
            protection(id, policy)
        }
        "grantDocumentPermission" => {
            let level = crate::reactor::input(&args["permission"], "permission")?;
            let user = user()?;
            if let Some(row) = policy.permissions(id) {
                let (known, count) = (row.grants.contains_key(&user), row.grants.len());
                has_room(
                    known,
                    count,
                    "too many accounts have a grant for this document",
                )?;
            }
            policy.grant_by(id, &user, level, actor, &now);
            document(
                id,
                policy.permissions(id).context("missing grant")?,
                &user,
                level,
            )
        }
        "grantOperationPermission" => {
            let user = user()?;
            let op = op()?;
            if let Some(row) = policy.permissions(id) {
                let users = row.operations.get(op);
                let what = "too many operations of this document have their own grants";
                has_room(users.is_some(), row.operations.len(), what)?;
                let known = users.is_some_and(|users| users.contains(&user));
                let count = users.map_or(0, |users| users.len());
                has_room(
                    known,
                    count,
                    "too many accounts have a grant for this operation",
                )?;
            }
            policy.grant_operation_by(id, op, &user, actor, &now);
            operation(
                id,
                policy.permissions(id).context("missing grant")?,
                op,
                &user,
            )
        }
        "revokeDocumentPermission" => {
            policy.revoke(id, &user()?);
            json!(true)
        }
        "revokeOperationPermission" => {
            policy.revoke_operation(id, op()?, &user()?);
            json!(true)
        }
        _ => bail!("unknown permission mutation"),
    })
}

#[async_trait]
impl Subgraph for AuthGraph {
    fn name(&self) -> &str {
        "auth"
    }
    fn sdl(&self) -> &str {
        include_str!("../schema/auth.graphql")
    }
    async fn resolve(&self, ctx: &RequestContext, req: FieldRequest) -> Result<Value> {
        ctx.valid()?;
        let field = req.field.as_str();
        let args = &req.arguments;
        if field == "userDocumentPermissions" {
            let Some(user) = ctx.subject.address.as_deref().map(str::to_ascii_lowercase) else {
                return Ok(json!([]));
            };
            let mut rows = vec![];
            ctx.host.visit_permissions(|id, row| {
                let level = row.grants.get(&user);
                rows.extend(level.map(|level| document(id, row, &user, *level)));
            })?;
            return Ok(Value::Array(rows));
        }
        let alias = crate::reactor::id(args, &["documentIdOrSlug", "documentId"])?;
        let key = ctx.host.reactor.resolve(&DocumentKey::main(alias)).await?;
        let id = key.document_id.as_str();
        if field == "canExecuteOperation" {
            return Ok(json!(ctx.can_change(id, required(args, "operationType")?)));
        }
        let actor = ctx
            .subject
            .address
            .as_deref()
            .context(Fault::UNAUTHENTICATED)?;
        if req.parent_type == "Mutation" {
            ensure!(
                !ctx.host.reactor.store().is_purged(id).await?,
                Fault::purged(id)
            );
            return ctx
                .manage(id, |policy, who| change(policy, who, id, field, args))
                .await;
        }
        ctx.host.permissions_of(id, |policy| {
        ensure!(policy.can_manage(id, Some(actor)), Fault::FORBIDDEN);
        let empty = DocumentPermissions::default();
        let row = policy.permissions(id).unwrap_or(&empty);
        match field {
            "documentProtection" => Ok(protection(id, policy)),
            "documentAccess" => Ok(json!({"documentId":id,"permissions":row.grants.iter()
                .map(|(user,level)|document(id,row,user,*level)).collect::<Vec<_>>()})),
            "operationPermissions" => {
                let op = required(args, "operationType")?;
                Ok(
                    json!({"documentId":id, "operationType":op, "userPermissions":row.operations.get(op).into_iter()
                    .flatten().map(|user|operation(id,row,op,user)).collect::<Vec<_>>() }),
                )
            }
            _ => bail!("unknown permission query"),
        }
        })?
    }
}
