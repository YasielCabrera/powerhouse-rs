use crate::{error::ToolError, jsonpath::Path};
use anyhow::{Context, Result, ensure};
use ph_sdk::Document;
use serde_json::{Value, json};

pub(crate) fn select(root: &Value, filter: &str) -> Result<Value> {
    matches(root, filter).map_err(|error| ToolError::invalid(format!("{error:#}")).into())
}
fn matches(root: &Value, filter: &str) -> Result<Value> {
    let path = Path::parse(filter).context("invalid JSONPath")?;
    let values = path.select(root)?;
    if path.is_definite() {
        return Ok(values.first().map_or(Value::Null, |value| (*value).clone()));
    }
    ensure!(values.len() <= 100_000, "filter matched too many values");
    let mut size = 0;
    let mut output = Vec::new();
    for v in values {
        size += serde_json::to_vec(v)?.len();
        ensure!(size <= 8_388_608, "filter result too large");
        output.push(v.clone());
    }
    Ok(Value::Array(output))
}

fn trim(value: &mut Value, depth: u8, truncated: &mut bool) {
    match value {
        Value::String(s) => {
            let n = s.encode_utf16().count();
            if n > 2000 {
                let mut units = 0;
                let prefix = s
                    .chars()
                    .take_while(|c| {
                        units += c.len_utf16();
                        units <= 2000
                    })
                    .collect::<String>();
                *s = format!("{prefix}…[+{} chars]", n - prefix.encode_utf16().count());
                *truncated = true;
            }
        }
        Value::Array(a) if !a.is_empty() && depth >= 8 => {
            *value = json!(format!("[array of {}]", a.len()));
            *truncated = true;
        }
        Value::Array(a) => {
            let n = a.len();
            a.truncate(25);
            for v in a.iter_mut() {
                trim(v, depth + 1, truncated)
            }
            if n > 25 {
                *truncated = true;
                a.push(json!(format!("…{} more items", n - 25)));
            }
        }
        Value::Object(o) if !o.is_empty() && depth >= 8 => {
            *value = json!(format!(
                "[object with keys: {}]",
                o.keys().cloned().collect::<Vec<_>>().join(", ")
            ));
            *truncated = true;
        }
        Value::Object(o) => {
            for v in o.values_mut() {
                trim(v, depth + 1, truncated)
            }
        }
        _ => (),
    }
}
pub(crate) fn summary(doc: &Document) -> Value {
    let h = &doc.header;
    let name = if h.name.is_empty() {
        doc.state["global"]["name"].as_str().unwrap_or("")
    } else {
        &h.name
    };
    json!({"id":h.id,"documentType":h.document_type,"name":name})
}

pub(crate) fn document(doc: &Document, args: &Value) -> Result<Value> {
    let mut out = summary(doc);
    let h = &doc.header;
    if !h.slug.is_empty() {
        out["slug"] = json!(h.slug)
    }
    out["branch"] = json!(h.branch);
    out["lastModifiedAtUtcIso"] = json!(h.last_modified_at_utc_iso);
    out["revision"] = json!(doc.revisions);
    let filter = args["filter"].as_str();
    let mut selected = if let Some(filter) = filter {
        select(&doc.state, filter)?
    } else {
        let mut state = json!({});
        for scope in ["global", "local"] {
            let v = &doc.state[scope];
            if !v.is_null()
                && !v.as_object().is_some_and(|o| o.is_empty())
                && !v.as_array().is_some_and(|a| a.is_empty())
            {
                state[scope] = v.clone()
            }
        }
        state
    };
    let mut truncated = false;
    if filter.is_none() || serde_json::to_string(&selected)?.encode_utf16().count() > 100_000 {
        trim(&mut selected, 0, &mut truncated)
    }
    if truncated {
        out["truncated"] = json!(true)
    }
    out["state"] = selected;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn filters_and_truncation() {
        let v = json!({"global":{"arr":[{"id":0},{"id":1}] }});
        assert_eq!(select(&v, "$.global.arr[(@.length-1)].id").unwrap(), 1);
        assert_eq!(
            select(&v, "$.global.arr[?(@.id == 0)].id").unwrap(),
            json!([0])
        );
        assert_eq!(select(&v, "$.global.arr[1].id").unwrap(), json!(1));
        assert!(select(&v, "$[?(eval())]").is_err());
        let mut v = json!(vec!["a".repeat(2007); 41]);
        let mut cut = false;
        trim(&mut v, 0, &mut cut);
        assert!(cut);
        assert_eq!(v[25], "…16 more items");
        assert!(v[0].as_str().unwrap().ends_with("…[+7 chars]"));
    }
}
