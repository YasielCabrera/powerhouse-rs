//! Declaration generation follows the structured wire descriptors. It does
//! not look at Rust member names or infer types from example state.
use anyhow::{Context, Result, bail, ensure};
use ph_model::{Model, Value};
use std::fmt::Write;

pub const HEADER: &str = r#"import type { Action, PHBaseState, MaterializedDocumentModelModule, UpgradeManifest, baseActions } from "document-model";
export declare const upgradeManifests: UpgradeManifest<readonly number[]>[];
"#;

fn ident(v: &Value) -> Result<&str> {
    let s = v.as_str().context("missing type name")?;
    ensure!(
        s.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'),
        "invalid JavaScript identifier {s}"
    );
    Ok(s)
}
pub(super) fn symbol(model: &Model) -> Result<String> {
    Ok(format!(
        "{}V{}",
        ident(&model.definition()["model"]["graphQLName"])?,
        model.version()
    ))
}

struct Types<'a> {
    spec: &'a Value,
    // Each version has an independent TypeScript namespace. Reused names in
    // two models must not accidentally merge declarations.
    prefix: &'a str,
}

impl Types<'_> {
    fn scalar(&self, n: &str) -> &'static str {
        match n {
            "Boolean" => "boolean",
            "Int" | "Float" | "Amount_Tokens" | "Amount_Percentage" | "Amount_Money" => "number",
            "Amount" => "{ value: number; unit?: string }",
            "Amount_Fiat" => "{ value: number; unit: string }",
            "Amount_Crypto" | "Amount_Currency" => "{ value: string; unit: string }",
            "String" | "ID" | "PHID" | "OID" | "OLabel" | "Currency" | "AttachmentRef"
            | "EthereumAddress" | "Address" | "Date" | "DateTime" | "EmailAddress" | "URL" => {
                "string"
            }
            _ => match self.spec["scalars"]
                .as_array()
                .and_then(|s| s.iter().find(|v| v["name"] == n))
                .and_then(|d| d["definition"]["representation"].as_str())
            {
                Some("string") => "string",
                Some("number") => "number",
                Some("boolean") => "boolean",
                Some("json-object") => "Record<string, unknown>",
                _ => "unknown",
            },
        }
    }
    fn reference(&self, r: &Value) -> Result<String> {
        if r.is_null() {
            return Ok("Record<string, never>".into());
        }
        let mut out = match r["kind"].as_str() {
            Some("scalar") => self.scalar(ident(&r["name"])?).to_owned(),
            Some("list") => format!("Array<{}>", self.reference(&r["item"])?),
            Some("named") => format!("{}_{}", self.prefix, ident(&r["name"])?),
            _ => bail!("unsupported model reference {r}"),
        };
        if r["required"] != true {
            out.push_str(" | null");
        }
        Ok(out)
    }
    fn record(&self, record: &Value) -> Result<String> {
        let fields = record["fields"].as_array().context("missing fields")?;
        if fields.is_empty() {
            return Ok("Record<string, never>".into());
        }
        let mut out = String::from("{ ");
        for f in fields {
            let key = f["key"].as_str().context("missing field key")?;
            let optional = if f["type"]["required"] != true || f.get("defaultValue").is_some() {
                "?"
            } else {
                ""
            };
            write!(
                out,
                "{}{optional}: {}; ",
                serde_json::to_string(key)?,
                self.reference(&f["type"])?
            )?;
        }
        out.push('}');
        Ok(out)
    }
    fn named(&self, ty: &Value) -> Result<String> {
        match ty["kind"].as_str() {
            Some("object" | "interface" | "input") => self.record(ty),
            Some("union") => Ok(ty["members"]
                .as_array()
                .context("missing members")?
                .iter()
                .map(|m| {
                    Ok(format!(
                        "({}_{} & {{ __typename: {} }})",
                        self.prefix,
                        ident(m)?,
                        m
                    ))
                })
                .collect::<Result<Vec<_>>>()?
                .join(" | ")),
            Some("enum") => Ok(ty["values"]
                .as_array()
                .context("missing enum values")?
                .iter()
                .map(|v| serde_json::to_string(&v["name"]))
                .collect::<serde_json::Result<Vec<_>>>()?
                .join(" | ")),
            _ => bail!("unsupported declaration {}", ty["kind"]),
        }
    }
}

pub(super) fn declarations(out: &mut String, model: &Model, symbol: &str) -> Result<()> {
    let spec = model.specification();
    let prefix = format!("_PH_{symbol}");
    let types = Types {
        spec,
        prefix: &prefix,
    };
    for ty in spec["types"].as_array().context("missing types")? {
        writeln!(
            out,
            "type {prefix}_{} = {};",
            ident(&ty["name"])?,
            types.named(ty)?
        )?;
    }
    let global = types.reference(&spec["state"]["global"]["root"])?;
    let local = types.reference(&spec["state"]["local"]["root"])?;
    writeln!(
        out,
        "export type {symbol}State = PHBaseState & {{ global: {global}; local: {local} }};"
    )?;
    writeln!(out, "export type {symbol}Actions = {{")?;
    for module in spec["modules"].as_array().context("missing module list")? {
        for op in module["operations"].as_array().context("missing actions")? {
            let input = types.record(&op["input"])?;
            let optional = if op["input"]["fields"].as_array().is_some_and(Vec::is_empty) {
                "?"
            } else {
                ""
            };
            writeln!(
                out,
                "  readonly {}: (input{optional}: {input}) => Action & {{ readonly input: {input}; readonly type: {}; readonly scope: {} }};",
                op["creatorKey"], op["actionType"], op["scope"]
            )?;
        }
    }
    writeln!(out, "}};")?;
    writeln!(
        out,
        "export declare const {symbol}: MaterializedDocumentModelModule<{symbol}State, {symbol}Actions & Omit<typeof baseActions, keyof {symbol}Actions>> & {{ readonly version: {} }};",
        model.version()
    )?;
    Ok(())
}
