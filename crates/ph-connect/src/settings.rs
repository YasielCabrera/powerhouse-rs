//! What one deployment can change in the public configuration of a site.
//! Everything else belongs to the build: other code depends on it, or a change
//! would open another browser store.
use crate::archive::normal;
use anyhow::{Result, bail, ensure};
use serde_json::Value;

enum Rule {
    Flag,
    Text,
    Number,
    Choice(&'static [&'static str]),
    /// An address on the web, or one that starts with `${origin}`. An empty
    /// text turns the feature off.
    Address,
    /// An address that its object cannot be without.
    Link,
    /// The scheme, the host and the port of a server, or `*` for all servers.
    Origin,
    /// An address, a data URI or an empty text. A deployment has no project
    /// files.
    Image,
    Either(&'static [Rule]),
    List(&'static Rule),
    Map(&'static Rule),
    Keys(&'static [(&'static str, Rule)]),
}
use Rule::*;

const SCHEMED: Rule = Either(&[Image, Keys(&[("light", Image), ("dark", Image)])]);
const COLOR: Rule = Either(&[Text, Keys(&[("light", Text), ("dark", Text)])]);
const LENGTH: Rule = Either(&[Number, Text]);
const EDGES: Rule = Keys(&[
    ("top", LENGTH),
    ("right", LENGTH),
    ("bottom", LENGTH),
    ("left", LENGTH),
]);
const LAYER: Rule = Keys(&[
    ("src", SCHEMED),
    ("position", EDGES),
    ("width", LENGTH),
    ("height", LENGTH),
    ("minWidth", LENGTH),
    ("minHeight", LENGTH),
    ("maxWidth", LENGTH),
    ("maxHeight", LENGTH),
    ("opacity", Number),
    ("fade", EDGES),
]);
const DRIVE: Rule = Keys(&[
    ("url", Link),
    ("name", Text),
    ("icon", Text),
    ("backend", Text),
    ("sync", Flag),
]);
const SECTION: Rule = Keys(&[("enabled", Flag), ("allowAdd", Flag), ("allowDelete", Flag)]);
const BACKEND: Rule = Keys(&[
    ("name", Text),
    ("url", Link),
    ("requestTimeoutMs", Number),
    (
        "breaker",
        Either(&[Flag, Keys(&[("failures", Number), ("openMs", Number)])]),
    ),
    ("realtime", Flag),
]);
/// The part of `connectRuntimeConfigSchema` that the page or the worker reads
/// only at runtime. `allowedOrigins` exists only in a Rust site.
const SETTINGS: Rule = Keys(&[(
    "connect",
    Keys(&[
        (
            "app",
            Keys(&[
                ("logLevel", Choice(&["debug", "info", "warn", "error"])),
                ("offline", Flag),
                ("cookieBanner", Flag),
            ]),
        ),
        ("ai", Keys(&[("assistantEnabled", Flag)])),
        ("branding", Keys(&[("appName", Text), ("icon", Image)])),
        (
            "home",
            Keys(&[(
                "background",
                Either(&[Image, Keys(&[("color", COLOR), ("layers", List(&LAYER))])]),
            )]),
        ),
        (
            "drives",
            Keys(&[
                ("allowAddDrive", Flag),
                ("defaultDrives", List(&DRIVE)),
                ("allowedOrigins", List(&Origin)),
                (
                    "preserveStrategy",
                    Choice(&["preserve-all", "preserve-by-url-and-detach"]),
                ),
                ("sections", Keys(&[("remote", SECTION), ("local", SECTION)])),
                (
                    "icons",
                    Keys(&[
                        ("localDrive", Image),
                        ("remoteDrive", Image),
                        ("folder", Image),
                        ("document", Image),
                        ("documents", Map(&Image)),
                    ]),
                ),
            ]),
        ),
        (
            "renown",
            Keys(&[
                ("url", Address),
                ("networkId", Text),
                ("chainId", Number),
                ("namespace", Text),
                ("switchboardUrl", Address),
                (
                    "adapters",
                    Keys(&[
                        (
                            "rainbow",
                            Keys(&[("walletConnectProjectId", Text), ("infuraProjectId", Text)]),
                        ),
                        (
                            "privy",
                            Keys(&[
                                ("appId", Text),
                                ("clientId", Text),
                                ("methods", List(&Text)),
                            ]),
                        ),
                    ]),
                ),
            ]),
        ),
        (
            "sentry",
            Keys(&[("dsn", Address), ("env", Text), ("tracing", Flag)]),
        ),
        (
            "openPanel",
            Keys(&[
                ("clientId", Text),
                ("apiUrl", Address),
                ("trackUiEvents", Flag),
                ("trackOperations", Flag),
            ]),
        ),
        (
            "instance",
            Keys(&[
                ("remoteBackends", List(&BACKEND)),
                (
                    "collections",
                    Map(&Keys(&[("backend", Text), ("sync", Flag)])),
                ),
                (
                    "router",
                    Keys(&[
                        ("newDrives", Text),
                        ("probeTimeoutMs", Number),
                        ("provisionalRouteMs", Number),
                    ]),
                ),
            ]),
        ),
    ]),
)]);

/// Merge like the container of TypeScript: `new` wins, lists are replaced and
/// `null` keeps the value of `base`.
pub fn merge(base: &mut Value, new: &Value) {
    match (base, new) {
        (_, Value::Null) => {}
        (Value::Object(base), Value::Object(new)) => {
            for (key, value) in new.iter().filter(|(_, value)| !value.is_null()) {
                merge(base.entry(key).or_insert(Value::Null), value);
            }
        }
        (base, new) => *base = new.clone(),
    }
}

/// The packaged configuration with the settings of a deployment.
pub(crate) fn apply(packaged: &Value, settings: &Value) -> Result<Value> {
    ensure!(
        settings.is_object(),
        "the settings of a Connect site must be a JSON object"
    );
    let mut settings = settings.clone();
    // The build stores another form of the same path.
    if let Some(path) = settings.pointer_mut("/connect/app/basePath")
        && let Value::String(text) = path
        && let Ok(text) = normal(text)
    {
        *path = text.into();
    }
    // The build stores this choice under another name, because a client that a
    // browser kept from an earlier site must not turn on screens that it lacks.
    if packaged.pointer("/connect/app/workflowScreens") == Some(&true.into())
        && settings.pointer("/connect/app/workflowsEnabled") == Some(&true.into())
        && let Some(Value::Object(app)) = settings.pointer_mut("/connect/app")
    {
        app.remove("workflowsEnabled");
    }
    check("", &settings, Some(packaged), &SETTINGS)?;
    let mut merged = packaged.clone();
    merge(&mut merged, &settings);
    Ok(merged)
}

fn check(at: &str, new: &Value, packaged: Option<&Value>, rule: &Rule) -> Result<()> {
    let expected = match (rule, new) {
        (Link, Value::String(text)) if address(text) => return Ok(()),
        (Address | Image, Value::String(text)) if text.is_empty() => return Ok(()),
        (_, Value::Null)
        | (Flag, Value::Bool(_))
        | (Text, Value::String(_))
        | (Number, Value::Number(_)) => return Ok(()),
        (Choice(names), Value::String(text)) if names.contains(&&**text) => return Ok(()),
        (Address, Value::String(text)) if address(text) => return Ok(()),
        (Origin, Value::String(text)) if text == "*" || origin(text) => return Ok(()),
        (Image, Value::String(text)) if address(text) || text.starts_with("data:image/") => {
            return Ok(());
        }
        (Either(rules), _) => {
            // The rule with the same JSON type has the better message.
            let mut last = Ok(());
            for rule in *rules {
                last = check(at, new, packaged, rule);
                if last.is_ok() || (new.is_object() && matches!(rule, Keys(_))) {
                    break;
                }
            }
            return last;
        }
        (List(rule), Value::Array(items)) => {
            for (i, item) in items.iter().enumerate() {
                ensure!(!item.is_null(), "{at}[{i}] is null");
                check(&format!("{at}[{i}]"), item, None, rule)?;
            }
            return Ok(());
        }
        (Map(rule), Value::Object(items)) => {
            for (key, item) in items {
                check(&format!("{at}.{key}"), item, None, rule)?;
            }
            return Ok(());
        }
        (Keys(rules), Value::Object(items)) => {
            for (key, item) in items {
                let name = format!("{at}.{key}");
                let name = name.trim_start_matches('.');
                let old = packaged.and_then(|v| v.get(key));
                if let Some((_, rule)) = rules.iter().find(|(known, _)| known == key) {
                    check(name, item, old, rule)?;
                    continue;
                }
                // A copy of the packaged file repeats its values.
                if let Some(key) = changed(name, old.unwrap_or(&Value::Null), item) {
                    bail!(
                        "{key} is not a setting that a deployment can change. Set it in powerhouse.config.json and build the site again"
                    );
                }
            }
            for (key, _) in rules.iter().filter(|(_, rule)| matches!(rule, Link)) {
                ensure!(
                    items.get(*key).is_some_and(|v| !v.is_null()),
                    "{at}.{key} is missing"
                );
            }
            return Ok(());
        }
        (Flag, _) => "true or false".into(),
        (Text, _) => "a text".into(),
        (Number, _) => "a number".into(),
        (Choice(names), _) => format!("one of {}", names.join(", ")),
        (Address | Link, _) => {
            "an http or https address, or one that starts with ${origin}/".into()
        }
        (Origin, _) => "an origin such as https://hub.example, or * for all servers".into(),
        (Image, _) => "the address of an image or a data URI. A deployment has no files".into(),
        (List(_), _) => "a list".into(),
        (Map(_) | Keys(_), _) => "an object".into(),
    };
    bail!("{at} must be {expected}")
}

/// The first key below `at` that `new` would change.
fn changed(at: &str, old: &Value, new: &Value) -> Option<String> {
    match (old, new) {
        (_, Value::Null) => None,
        (Value::Object(_) | Value::Null, Value::Object(new)) => {
            new.iter().find_map(|(key, new)| {
                let old = old.get(key).unwrap_or(&Value::Null);
                changed(&format!("{at}.{key}"), old, new)
            })
        }
        _ => (old != new).then(|| at.into()),
    }
}

fn origin(text: &str) -> bool {
    ["https://", "http://"]
        .iter()
        .filter_map(|scheme| text.strip_prefix(scheme))
        .map(|rest| rest.strip_suffix('/').unwrap_or(rest))
        .any(|host| {
            !host.is_empty() && !host.contains(|c: char| c.is_whitespace() || "/?#@*".contains(c))
        })
}

fn address(text: &str) -> bool {
    text == "${origin}"
        || ["${origin}/", "https://", "http://"].iter().any(|start| {
            text.strip_prefix(start)
                .is_some_and(|rest| *start == "${origin}/" || !rest.is_empty())
        }) && !text.contains(char::is_whitespace)
}
