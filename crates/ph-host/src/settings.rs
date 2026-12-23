//! The settings of a host file. The types refuse unknown keys, as the strict
//! schemas of host-core, of its runners and of Connect do. An error names the
//! member and the key, and never a value, because a value can come from the
//! environment of the operator.
use super::*;
use serde::de::{Deserializer, IntoDeserializer, MapAccess, Visitor, value::MapAccessDeserializer};
use std::{fmt, marker::PhantomData, num::NonZeroU16};

/// Read one section of a member.
pub(crate) fn parse<T: Default + for<'de> Deserialize<'de>>(
    member: &str,
    section: &str,
    value: &Value,
) -> Result<T> {
    if value.is_null() {
        return Ok(T::default());
    }
    serde_path_to_error::deserialize(value).map_err(|error| {
        let at = error.path().to_string();
        let at = if at == "." {
            section.to_owned()
        } else {
            format!("{section}.{at}")
        };
        explain(member, &at, &error.inner().to_string())
    })
}

/// serde repeats the value that it refuses. Keep only what it expected.
fn explain(member: &str, at: &str, error: &str) -> anyhow::Error {
    let expected = error.rsplit_once("expected ").map(|(_, rest)| rest);
    let expected = match expected {
        Some("u16") => "a number from 0 to 65535",
        Some("u32" | "u64" | "usize") => "a whole number",
        Some("a nonzero u16") => "a number from 1 to 65535",
        Some("a sequence") => "a list",
        Some("a map") => "an object",
        Some(text) if text.starts_with("struct ") => "an object",
        Some(text) => text,
        None => "",
    };
    if let Some(field) = error.strip_prefix("unknown field `") {
        let field = field.split('`').next().unwrap_or_default();
        // The path can end before the key that is wrong.
        let last = at.rsplit('.').next().unwrap_or_default();
        let at = if last == field {
            at.to_owned()
        } else {
            format!("{at}.{field}")
        };
        return anyhow::anyhow!("{member}: unknown setting {at}, expected {expected}");
    }
    if error.starts_with("missing field") {
        return anyhow::anyhow!("{member}: {at} has a {error}");
    }
    if expected.is_empty() {
        anyhow::anyhow!("{member}: {at} is not valid")
    } else {
        anyhow::anyhow!("{member}: {at} must be {expected}")
    }
}

/// An absent key is no setting. `null` is a value, which most keys refuse.
pub(crate) fn set<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    input: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(input).map(Some)
}

/// Every key is optional here, because a wrapper of a compound host changes
/// only some of them. Some keys exist only for the check.
macro_rules! settings {
    ($($(#[$note:meta])* $name:ident { $($(#[$at:meta])* $field:ident: $type:ty,)* })*) => {$(
        $(#[$note])*
        #[allow(dead_code)]
        #[derive(Clone, Debug, Default, Deserialize)]
        #[serde(default, rename_all = "camelCase", deny_unknown_fields)]
        pub(crate) struct $name {
            $($(#[$at])* #[serde(deserialize_with = "crate::settings::set")] pub $field: Option<$type>,)*
        }
    )*};
}
macro_rules! choices {
    ($($name:ident { $($(#[$at:meta])* $value:ident)* })*) => {$(
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
        #[serde(rename_all = "kebab-case")]
        pub(crate) enum $name { $($(#[$at])* $value),* }
    )*};
}

pub(crate) use {choices, settings};

/// A key that takes a plain value or an object.
#[derive(Clone, Debug)]
pub(crate) enum Or<S, T> {
    Plain(S),
    #[allow(dead_code)]
    Object(T),
}
impl<'de, S: Deserialize<'de>, T: Deserialize<'de>> Deserialize<'de> for Or<S, T> {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        struct Either<S, T>(PhantomData<(S, T)>);
        impl<'de, S: Deserialize<'de>, T: Deserialize<'de>> Visitor<'de> for Either<S, T> {
            type Value = Or<S, T>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("text, true, false or an object")
            }
            fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Self::Value, E> {
                S::deserialize(v.into_deserializer()).map(Or::Plain)
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                S::deserialize(v.into_deserializer()).map(Or::Plain)
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Or::Object)
            }
        }
        input.deserialize_any(Either(PhantomData))
    }
}

/// A value with a check of its own.
macro_rules! checked {
    ($($name:ident = $test:expr, $expected:literal;)*) => {$(
        #[derive(Clone, Debug)]
        pub(crate) struct $name(#[allow(dead_code)] pub Value);
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
                let test: fn(&Value) -> bool = $test;
                let value = Value::deserialize(input)?;
                if test(&value) {
                    return Ok(Self(value));
                }
                Err(serde::de::Error::custom(concat!("expected ", $expected)))
            }
        }
    )*};
}
checked! {
    False = |v| v == false, "false or an object";
    Yes = |v| v == true, "true";
    Folder = |v| v == false || v.is_string(), "a folder or false";
    Length = |v| v.is_number() || v.is_string(), "a number or a CSS length";
    Expression = |v| v.is_string()
        || v["source"].is_string()
            && v["flags"].as_str().is_some_and(|_| true) == v.get("flags").is_some()
            && v.as_object().is_some_and(|o| o.len() == 1 + usize::from(o.contains_key("flags"))),
        "text or an object with source and flags";
}

choices! {
    Kind { InProcess Worker Remote }
    StorageKind { Idb Memory Path Postgres }
    LogLevel { Debug Info Warn Error }
    Animation { Pulse Spin None }
    Preserve { PreserveAll PreserveByUrlAndDetach }
    Display { Fullscreen Standalone MinimalUi Browser }
    LaunchType { SingleClient MultipleClients }
    ClientMode { Auto FocusExisting NavigateExisting NavigateNew }
}
impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::InProcess => "in-process",
            Self::Worker => "worker",
            Self::Remote => "remote",
        }
    }
}

settings! {
    Profile { app_id: String, name: String, description: String, icon: String, }
    Reactor {
        backends: BTreeMap<String, Backend>,
        placement: Placement,
        router: Router,
        protocol: Protocol,
        workflows: bool,
        renown: ReactorRenown,
        namespace: String,
        drives: Vec<DriveDeclaration>,
    }
    Backend {
        kind: Kind,
        storage: Storage,
        read_model: ReadModel,
        packages: BackendPackages,
        remote: Remote,
    }
    Storage { kind: StorageKind, data_dir: String, url: String, }
    ReadModel { url: String, }
    BackendPackages { cdn_url: String, specs: Vec<String>, dynamic: bool, }
    Remote {
        url: String,
        request_timeout_ms: u64,
        breaker: Or<False, Breaker>,
        realtime: bool,
    }
    Breaker { failures: u64, open_ms: u64, }
    Placement { primary: String, drives: BTreeMap<String, String>, new_drives: String, }
    Router { probe_timeout_ms: u64, provisional_route_ms: u64, }
    ReactorRenown { url: String, network_id: String, chain_id: u64, }

    SwitchboardRunner {
        module: String,
        default_verb: String,
        port: u16,
        host: String,
        plugins: Vec<Value>,
        strict_port: bool,
        dev: bool,
        out_dir: String,
    }
    ConnectRunner {
        module: String,
        default_verb: String,
        port: NonZeroU16,
        host: String,
        plugins: Vec<Value>,
        open_browser: bool,
        strict_port: bool,
        out_dir: String,
        csp_registry_sync: bool,
        routes: Folder,
        proxy: Proxy,
        dev_plugins: Vec<Value>,
    }
    Proxy { target: String, }
    DesktopRunner {
        module: String,
        default_verb: String,
        port: NonZeroU16,
        host: String,
        plugins: Vec<Value>,
        shell: Shell,
        vendor_stack: bool,
        ph_cli_version: String,
        ph_cli_spec: String,
        bundle_backend: bool,
    }
    Shell { project: String, window: ShellWindow, tray: bool, file_associations: Vec<String>, }
    ShellWindow { title: String, width: u32, height: u32, }
    Wiring { start_order: Vec<String>, runtime_record: bool, csp_registry_sync: bool, }
    SwitchboardConfig { switchboard: layer::Layer, }

    ConnectConfig {
        branding: Branding,
        home: Home,
        app: App,
        ai: Ai,
        packages: ConnectPackages,
        drives: ConnectDrives,
        renown: ConnectRenown,
        sentry: Sentry,
        open_panel: OpenPanel,
        instance: Instance,
        reactor: Protocol,
        pwa: Pwa,
    }
    Branding {
        app_name: Option<String>,
        icon: Option<String>,
        favicon: Option<String>,
        loader: Option<Or<String, Loader>>,
    }
    Loader { src: String, animation: Option<Animation>, size: Option<f64>, }
    Home { background: Option<Or<String, Background>>, }
    Background { color: Option<Or<String, Schemed>>, layers: Vec<Layer>, }
    Schemed { light: String, dark: Option<String>, }
    Layer {
        src: Or<String, Schemed>,
        position: Option<Edges>,
        width: Option<Length>,
        height: Option<Length>,
        min_width: Option<Length>,
        min_height: Option<Length>,
        max_width: Option<Length>,
        max_height: Option<Length>,
        opacity: Option<f64>,
        fade: Option<Edges>,
    }
    Edges {
        top: Option<Length>,
        right: Option<Length>,
        bottom: Option<Length>,
        left: Option<Length>,
    }
    App {
        log_level: LogLevel,
        base_path: String,
        offline: bool,
        studio_mode: bool,
        cookie_banner: bool,
        workflows_enabled: bool,
    }
    Ai { assistant_enabled: bool, }
    ConnectPackages { external_enabled: bool, live_reload: bool, }
    ConnectDrives {
        allow_add_drive: bool,
        default_drives: Vec<DefaultDrive>,
        preserve_strategy: Preserve,
        sections: Sections,
        icons: Option<Icons>,
    }
    DefaultDrive {
        url: String,
        local: Yes,
        id: String,
        name: Option<String>,
        icon: Option<String>,
        app: String,
    }
    Sections { remote: Section, local: Section, }
    Section { enabled: bool, allow_add: bool, allow_delete: bool, }
    Icons {
        local_drive: Option<String>,
        remote_drive: Option<String>,
        folder: Option<String>,
        document: Option<String>,
        documents: Option<BTreeMap<String, String>>,
    }
    ConnectRenown {
        url: String,
        network_id: String,
        chain_id: f64,
        namespace: String,
        switchboard_url: String,
        adapters: Adapters,
    }
    Adapters { rainbow: Rainbow, privy: Privy, }
    Rainbow { wallet_connect_project_id: String, infura_project_id: String, }
    Privy { app_id: String, client_id: String, methods: Vec<String>, }
    Sentry { dsn: Option<String>, env: String, tracing: bool, }
    OpenPanel {
        client_id: String,
        api_url: String,
        track_ui_events: bool,
        track_operations: bool,
    }
    Instance { namespace: Option<String>, reactor_worker: bool, multi_reactor: bool, }
    Pwa {
        manifest: Manifest,
        glob_patterns: Vec<String>,
        glob_ignores: Vec<String>,
        maximum_file_size_to_cache_in_bytes: f64,
        runtime_caching: Vec<Caching>,
        navigate_fallback_denylist: Vec<Expression>,
    }
    Manifest {
        name: String,
        #[serde(rename = "short_name")]
        short_name: String,
        description: String,
        #[serde(rename = "theme_color")]
        theme_color: String,
        #[serde(rename = "background_color")]
        background_color: String,
        display: Display,
        #[serde(rename = "start_url")]
        start_url: String,
        scope: String,
        icons: Vec<Icon>,
        #[serde(rename = "file_handlers")]
        file_handlers: Vec<FileHandler>,
        #[serde(rename = "launch_handler")]
        launch_handler: LaunchHandler,
    }
    Icon { src: String, sizes: String, r#type: String, purpose: String, }
    FileHandler {
        accept: BTreeMap<String, Vec<String>>,
        icons: Vec<Icon>,
        #[serde(rename = "launch_type")]
        launch_type: LaunchType,
    }
    LaunchHandler {
        #[serde(rename = "client_mode")]
        client_mode: ClientMode,
    }
    Caching {
        url_pattern: Expression,
        handler: String,
        method: String,
        options: CachingOptions,
    }
    CachingOptions {
        cache_name: String,
        network_timeout_seconds: f64,
        expiration: Expiration,
        cacheable_response: CacheableResponse,
    }
    Expiration { max_entries: f64, max_age_seconds: f64, }
    CacheableResponse { statuses: Vec<f64>, headers: BTreeMap<String, String>, }
}

/// One member with the types of its runner.
pub(crate) struct Member<R, C> {
    /// How messages name this member.
    pub label: String,
    /// What it does. It selects the plugins.
    pub verb: Verb,
    pub name: String,
    pub profile: Profile,
    pub runner: R,
    pub reactor: Reactor,
    pub config: C,
}
impl<R, C> Member<R, C>
where
    R: Default + for<'de> Deserialize<'de>,
    C: Default + for<'de> Deserialize<'de>,
{
    pub fn read(label: String, verb: Verb, host: &Host) -> Result<Self> {
        let member = Self {
            verb,
            name: host.name.clone(),
            profile: parse(&label, "profile", &host.profile)?,
            runner: parse(&label, "runner", &host.runner)?,
            reactor: parse(&label, "reactor", &host.reactor)?,
            config: parse(&label, "config", &host.config)?,
            label,
        };
        member
            .reactor
            .validate()
            .with_context(|| member.label.clone())?;
        Ok(member)
    }
    /// A setting that this port does not need or does not have.
    pub fn unused(&self, key: &str, why: &str) -> String {
        format!("{}: {key} has no effect here. {why}", self.label)
    }
    pub fn plugins(&self, entries: Option<&Vec<Value>>) -> Result<Vec<plugins::Selection>> {
        let Some(entries) = entries else {
            return Ok(vec![]);
        };
        plugins::active(&json!(entries), self.verb.name()).map_err(|error| {
            // The errors of serde can repeat a value.
            match error.downcast_ref::<serde_json::Error>() {
                Some(cause) => explain(&self.label, "runner.plugins", &cause.to_string()),
                None => error.context(format!("{}: runner.plugins", self.label)),
            }
        })
    }
}

impl Reactor {
    pub fn protocol(&self) -> Result<Protocol> {
        let mut protocol = self.protocol.clone().unwrap_or_default();
        // A TS host with no explicit flags uses the TS fleet defaults.
        protocol.feature_flags.get_or_insert_default();
        protocol.resolve()?;
        Ok(protocol)
    }
    pub fn drives(&self) -> Vec<DriveDeclaration> {
        self.drives.clone().unwrap_or_default()
    }
    fn validate(&self) -> Result<()> {
        let none = BTreeMap::new();
        let backends = self.backends.as_ref().unwrap_or(&none);
        for (name, backend) in backends {
            let at = format!("reactor.backends.{name}");
            let kind = backend
                .kind
                .with_context(|| format!("{at}.kind is missing"))?;
            if let Some(storage) = &backend.storage {
                ensure!(storage.kind.is_some(), "{at}.storage.kind is missing");
            }
            let remote = backend.remote.as_ref();
            if kind == Kind::Remote {
                ensure!(
                    remote.is_some_and(|remote| remote.url.is_some()),
                    "{at}.remote.url is missing. It is the address of a drive, such as https://example.org/d/team"
                );
            } else if let Some(remote) = remote {
                for (key, set) in [
                    ("requestTimeoutMs", remote.request_timeout_ms.is_some()),
                    ("breaker", remote.breaker.is_some()),
                    ("realtime", remote.realtime.is_some()),
                ] {
                    ensure!(
                        !set,
                        "{at}.remote.{key} applies only to a remote backend, and this one is {}",
                        kind.name()
                    );
                }
            }
        }
        if let Some(placement) = &self.placement {
            let names = || match backends.keys().map(String::as_str).collect::<Vec<_>>() {
                names if names.is_empty() => "none".to_owned(),
                names => names.join(", "),
            };
            let drives = placement.drives.iter().flatten();
            let drives = drives.map(|(slug, name)| (format!("drives.{slug}"), name));
            let single = [
                ("primary", &placement.primary),
                ("newDrives", &placement.new_drives),
            ];
            let single = single
                .into_iter()
                .filter_map(|(key, name)| Some((key.to_owned(), name.as_ref()?)));
            for (key, name) in drives.chain(single) {
                ensure!(
                    backends.contains_key(name),
                    "reactor.placement.{key} names a backend that is not in reactor.backends ({})",
                    names()
                );
            }
        }
        Ok(())
    }
}

impl Wiring {
    pub fn validate(&self, label: &str, members: &BTreeMap<String, Child>) -> Result<()> {
        let order = self.start_order.as_deref().unwrap_or_default();
        for (i, name) in order.iter().enumerate() {
            ensure!(
                members.contains_key(name),
                "{label}: config.startOrder.{i} names no member. Members: {}",
                members.keys().cloned().collect::<Vec<_>>().join(", ")
            );
            ensure!(
                !order[..i].contains(name),
                "{label}: config.startOrder.{i} names the member {name} again"
            );
        }
        Ok(())
    }
}
