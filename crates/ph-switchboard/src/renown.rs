//! The direct Renown SDK contract. Authorizing a device does not grant it
//! any extra permissions on documents. Those remain with the Reactor.
use anyhow::{Context, Result, bail, ensure};
use ph_api::{FieldRequest, RequestContext, Subgraph, async_trait};
use ph_identity::{Claims, Credentials, IdentityError, ProfileUpdate, RenownAuth, RenownRecord};
use ph_wire::Fault;
use serde_json::{Value, json};

pub(crate) struct Directory(pub(crate) Credentials);

fn required<'a>(obj: &'a Value, name: &str) -> Result<&'a str> {
    obj[name]
        .as_str()
        .with_context(|| format!("expected {name}"))
}
fn string(obj: &Value, name: &str) -> Option<String> {
    obj[name].as_str().map(str::to_owned)
}
fn method<'a>(caller: Option<&'a Claims>, args: &'a Value) -> Result<RenownAuth<'a>> {
    match (
        caller,
        args["signature"].as_str(),
        args["timestamp"].as_str(),
    ) {
        (Some(c), None, None) => Ok(RenownAuth::Bearer(c)),
        (None, Some(signature), Some(timestamp)) => Ok(RenownAuth::Personal {
            signature,
            timestamp,
        }),
        _ => bail!("expected a single Renown authorization"),
    }
}
fn row(record: RenownRecord) -> Value {
    let c = record.credential;
    let p = &c["proof"];
    json!({
        "documentId":record.document_id, "credentialId":c["id"],"context":c["@context"],"type":c["type"],
        "issuerId":c["issuer"]["id"],"issuerEthereumAddress":c["issuer"]["ethereumAddress"],
        "issuanceDate":c["issuanceDate"],"expirationDate":c["expirationDate"],
        "credentialSubjectId":c["credentialSubject"]["id"],"credentialSubjectApp":c["credentialSubject"]["app"],
        "credentialStatusId":null,"credentialStatusType":null,
        "credentialSchemaId":c["credentialSchema"]["id"],"credentialSchemaType":c["credentialSchema"]["type"],
        "proofVerificationMethod":p["verificationMethod"],"proofEthereumAddress":p["ethereumAddress"],
        "proofCreated":p["created"],"proofPurpose":p["proofPurpose"],"proofType":p["type"],
        "proofValue":p["proofValue"],"proofEip712Domain":p["eip712"]["domain"].to_string(),
        "proofEip712PrimaryType":p["eip712"]["primaryType"],"revoked":record.revoked
    })
}
#[async_trait]
impl Subgraph for Directory {
    fn name(&self) -> &str {
        "renown"
    }
    fn sdl(&self) -> &str {
        include_str!("renown.graphql")
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value> {
        ctx.valid()?;
        let directory = self.0.clone();
        let caller = ctx.user().cloned();
        if directory.blocks() {
            let answer = move || answer(&directory, &request, caller.as_ref());
            return ph_rt::spawn_blocking(answer).await?;
        }
        if request.parent_type == "Query" {
            directory.refresh().await?;
            return answer(&directory, &request, caller.as_ref());
        }
        let edit = |directory: &Credentials| answer(directory, &request, caller.as_ref());
        directory.change(edit).await
    }
}
fn answer(
    directory: &Credentials,
    request: &FieldRequest,
    caller: Option<&Claims>,
) -> Result<Value> {
    let now = chrono::Utc::now();
    let args = &request.arguments;
    let input = &args["input"];
    Ok(match request.field.as_str() {
        "renownCredentials" => {
            let records = directory.records(
                required(input, "ethAddress")?,
                required(input, "did")?,
                input["includeRevoked"].as_bool().unwrap_or_default(),
            )?;
            Value::Array(records.into_iter().map(row).collect())
        }
        "renownUsers" => {
            let accounts: Vec<String> = serde_json::from_value(input["ethAddresses"].clone())?;
            serde_json::to_value(directory.profiles(&accounts)?)?
        }
        "renown_issueCredential" => {
            ensure!(
                ["username", "userImage", "userDocId"]
                    .iter()
                    .all(|k| args[*k].is_null()),
                "update a profile with renown_upsertProfile"
            );
            let mut proof = input.clone();
            let obj = proof.as_object_mut().context("invalid credential")?;
            let context = obj.remove("context").context("missing issuer context")?;
            obj.insert("@context".into(), context);
            let issued = directory.issue(proof, now.timestamp());
            Value::String(issued.map_err(|error| match error {
                IdentityError::TooManyCredentials | IdentityError::TooManyRevoked => {
                    anyhow::Error::from(Fault::FORBIDDEN.because(error.to_string()))
                }
                IdentityError::DirectoryFull => {
                    anyhow::Error::from(Fault::STORE_FULL.because(error.to_string()))
                }
                error => anyhow::Error::from(error),
            })?)
        }
        "renown_upsertProfile" => {
            let update = ProfileUpdate {
                username: string(args, "username"),
                user_image: string(args, "userImage"),
            };
            Value::String(directory.upsert_profile(
                required(args, "address")?,
                update,
                method(caller, args)?,
                now.timestamp_millis(),
            )?)
        }
        "renown_revokeCredential" => Value::Bool(directory.revoke_issued(
            required(args, "credentialId")?,
            method(caller, args)?,
            now.timestamp_millis(),
        )?),
        _ => bail!("unknown Renown field"),
    })
}
