//! Host-core ordering is independent of executable plugin implementations.
//! Contributions retain declaration order and provenance. Hook order instead
//! uses stable buckets followed by dependency-first depth-first traversal.
use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// A normalized entry in a host's composition after verb filtering.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    /// The name of the plugin module.
    pub module: String,
    /// The settings of the plugin.
    #[serde(default)]
    pub config: serde_json::Map<String, Value>,
}

/// The original host author may write either a module name or an object.
/// Duplicates are invalid even when only one entry is active for this verb.
pub fn active(entries: &Value, verb: &str) -> Result<Vec<Selection>> {
    let mut seen = std::collections::BTreeSet::new();
    let mut result = Vec::new();
    for entry in entries
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("runner.plugins must be an array"))?
    {
        let mut entry = if let Some(module) = entry.as_str() {
            serde_json::json!({"module":module})
        } else {
            entry.clone()
        };
        let obj = entry
            .as_object_mut()
            .ok_or_else(|| anyhow::anyhow!("invalid plugin entry"))?;
        let enabled = obj
            .remove("enabled")
            .map(serde_json::from_value::<bool>)
            .transpose()?
            .unwrap_or(true);
        let matches = match obj.remove("verbs") {
            None => true,
            Some(v) if v == "*" => true,
            Some(v) => {
                let verbs: Vec<String> = serde_json::from_value(v)?;
                ensure!(
                    !verbs.is_empty() && verbs.iter().all(|s| !s.is_empty()),
                    "invalid plugin verbs"
                );
                verbs.iter().any(|v| v == verb)
            }
        };
        let selection: Selection = serde_json::from_value(entry)?;
        ensure!(!selection.module.is_empty(), "empty plugin module");
        ensure!(
            seen.insert(selection.module.clone()),
            "duplicate plugin module {}",
            selection.module
        );
        if enabled && matches {
            result.push(selection);
        }
    }
    Ok(result)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Order {
    Pre,
    #[default]
    Normal,
    Post,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Provenance {
    BuiltIn,
    #[default]
    Local,
    Dependency,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Manifest {
    pub name: String,
    pub applies_to: Option<String>,
    pub enforce: Order,
    pub depends_on: Vec<String>,
    pub contributions: BTreeMap<String, Vec<Value>>,
}
impl Manifest {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Source {
    pub plugin_name: String,
    pub provenance: Provenance,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Contribution {
    pub value: Value,
    pub source: Source,
}
pub type Contributions = BTreeMap<String, Vec<Contribution>>;

#[derive(Clone, Debug, Default, Serialize)]
pub struct Composition {
    pub order: Vec<usize>,
    pub contributions: Contributions,
}

impl Composition {
    pub fn new(target: &str, plugins: &[(Provenance, Manifest)]) -> Result<Self> {
        let mut by_name = BTreeMap::new();
        for (i, (_, plugin)) in plugins.iter().enumerate() {
            ph_wire::validate_name(&plugin.name)?;
            ensure!(
                by_name.insert(&plugin.name, i).is_none(),
                "duplicate plugin {}",
                plugin.name
            );
            let applies = plugin.applies_to.as_deref().unwrap_or("reactor");
            ensure!(
                target == applies
                    || (applies == "reactor"
                        && matches!(target, "switchboard" | "connect" | "mastra")),
                "{} requires a {applies} host, received {target}",
                plugin.name
            );
        }
        let mut result = Self::default();
        let mut indexes: Vec<usize> = (0..plugins.len()).collect();
        indexes.sort_by_key(|i| plugins[*i].1.enforce);
        // Explicit stack handles a deeply nested graph without recursion.
        let mut state = vec![0u8; plugins.len()];
        for root in &indexes {
            if state[*root] == 2 {
                continue;
            }
            let mut stack = vec![(*root, 0)];
            state[*root] = 1;
            while let Some((id, edge)) = stack.last_mut() {
                let plugin = &plugins[*id].1;
                let Some(dep) = plugin.depends_on.get(*edge) else {
                    state[*id] = 2;
                    result.order.push(*id);
                    stack.pop();
                    continue;
                };
                *edge += 1;
                let Some(&i) = by_name.get(dep) else {
                    bail!("Plugin {} depends on missing plugin {dep}", plugin.name)
                };
                match state[i] {
                    0 => {
                        state[i] = 1;
                        stack.push((i, 0));
                    }
                    1 => {
                        let chain = stack
                            .iter()
                            .map(|(i, _)| plugins[*i].1.name.as_str())
                            .chain(std::iter::once(dep.as_str()))
                            .collect::<Vec<_>>()
                            .join(" -> ");
                        bail!("Plugin dependency cycle: {chain}")
                    }
                    _ => {}
                }
            }
        }
        // Start with registration order again. A pre hook does not change
        // precedence when two plugins contribute a value to the same slot.
        let mut indexes: Vec<_> = plugins.iter().collect();
        indexes.sort_by_key(|(provenance, _)| *provenance);
        for (provenance, plugin) in indexes {
            let source = Source {
                plugin_name: plugin.name.clone(),
                provenance: *provenance,
            };
            for (kind, values) in &plugin.contributions {
                let list = result.contributions.entry(kind.clone()).or_default();
                list.extend(values.iter().map(|value| Contribution {
                    value: value.clone(),
                    source: source.clone(),
                }));
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordering_and_contribution_precedence_are_independent() -> Result<()> {
        let plugin = |name: &str, bucket, source, dependency: Option<&str>| {
            let mut plugin = Manifest::new(name);
            plugin.enforce = bucket;
            plugin.depends_on = dependency.into_iter().map(str::to_owned).collect();
            plugin
                .contributions
                .insert("packages".into(), vec![name.into()]);
            (source, plugin)
        };
        let mut plugins = vec![
            plugin("dep", Order::Post, Provenance::Dependency, None),
            plugin("first", Order::Pre, Provenance::Local, Some("dep")),
            plugin("another", Order::Normal, Provenance::Local, None),
            plugin("builtin", Order::Pre, Provenance::BuiltIn, None),
        ];
        let c = Composition::new("switchboard", &plugins)?;
        assert_eq!(c.order, [0, 1, 3, 2]);
        assert_eq!(
            c.contributions["packages"]
                .iter()
                .map(|c| c.source.plugin_name.as_str())
                .collect::<Vec<_>>(),
            ["builtin", "first", "another", "dep"]
        );
        assert!(Composition::new("compound", &plugins).is_err());
        plugins[0].1.depends_on = vec!["first".into()];
        assert!(
            Composition::new("switchboard", &plugins)
                .unwrap_err()
                .to_string()
                .contains("first -> dep -> first")
        );
        plugins[0].1.depends_on = vec!["absent".into()];
        assert!(Composition::new("switchboard", &plugins).is_err());
        plugins.push(plugins[0].clone());
        assert!(Composition::new("connect", &plugins).is_err());
        Ok(())
    }
}
