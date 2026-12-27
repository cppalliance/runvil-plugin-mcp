//! Application-scoped MCP connections, Host permissions and frozen run catalogs.

mod entry;
mod policy;
mod prelude;
mod profile;
mod script;
mod server;
mod structured;

use policy::Policy;
use profile::Profile;
use runvil_plugin_sdk::{
    BoxFuture, Caller, LuaError, LuaPrelude, LuaValue, Pack, PackInfo, Plugin, PluginHost,
    PluginRun, Preparation, Refusal, RenderContext, ToolCall, ToolError, ToolErrorKind, ToolInfo,
    ToolOutput,
};
use serde_json::{Value, json};
use server::{Server, State};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};
use tokio::{
    runtime::{Builder, Handle},
    sync::watch,
};

const MAX_SERVERS: usize = 128;
const MAX_RUN_TOOLS: usize = 4096;
const MAX_RUN_BYTES: usize = 8 * 1024 * 1024;

#[cfg(feature = "export")]
runvil_plugin_sdk::export_plugin!(Mcp);

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(result, "{byte:02x}");
    }
    result
}

/// One loaded Plugin for the application. Missing configuration offers no tools.
pub struct Mcp {
    servers: Arc<Servers>,
    thread: Option<(
        tokio::sync::oneshot::Sender<()>,
        std::thread::JoinHandle<()>,
    )>,
}

#[derive(Default)]
struct Servers {
    connections: BTreeMap<String, Server>,
    runtime: Option<Handle>,
    deferred: bool,
}

impl Drop for Mcp {
    fn drop(&mut self) {
        if let Some((stop, thread)) = self.thread.take() {
            for server in self.servers.connections.values() {
                if let Some(connection) = &server.connection {
                    connection.abort();
                }
            }
            let _ = stop.send(());
            let _ = thread.join();
        }
    }
}

fn valid_namespace(name: &str) -> bool {
    !name.is_empty() && name.len() <= 256 && !name.chars().any(char::is_control)
}

struct Credentials {
    deferred: bool,
    file_servers: serde_json::Map<String, Value>,
    resolved_servers: serde_json::Map<String, Value>,
}

impl Credentials {
    fn parse(raw: &str) -> Result<Self, Refusal> {
        use serde::de::DeserializeSeed as _;
        let mut deserializer = serde_json::Deserializer::from_str(raw);
        let credentials = CredentialsSeed
            .deserialize(&mut deserializer)
            .map_err(|err| Refusal::new(err.to_string()))?;
        deserializer
            .end()
            .map_err(|_| Refusal::new("invalid application configuration"))?;
        Ok(credentials)
    }
}

struct CredentialsSeed;

impl<'de> serde::de::DeserializeSeed<'de> for CredentialsSeed {
    type Value = Credentials;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_map(CredentialsVisitor)
    }
}

struct CredentialsVisitor;

impl<'de> serde::de::Visitor<'de> for CredentialsVisitor {
    type Value = Credentials;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("application configuration object")
    }

    fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut deferred = None;
        let mut file_servers = None;
        let mut resolved_servers = None;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "mcpDeferred" => {
                    if deferred.is_some() {
                        return Err(serde::de::Error::custom("duplicate mcpDeferred setting"));
                    }
                    deferred =
                        Some(map.next_value::<bool>().map_err(|_| {
                            serde::de::Error::custom("mcpDeferred must be a boolean")
                        })?);
                }
                "mcpServers" => {
                    if file_servers.is_some() {
                        return Err(serde::de::Error::custom("duplicate mcpServers object"));
                    }
                    let value = map.next_value_seed(UniqueValue)?;
                    file_servers = Some(match value {
                        Value::Null => serde_json::Map::new(),
                        Value::Object(entries) => entries,
                        _ => return Err(serde::de::Error::custom("mcpServers requires an object")),
                    });
                }
                "mcpResolvedServers" => {
                    if resolved_servers.is_some() {
                        return Err(serde::de::Error::custom(
                            "duplicate mcpResolvedServers object",
                        ));
                    }
                    let value = map.next_value_seed(UniqueValue)?;
                    resolved_servers = Some(match value {
                        Value::Null => serde_json::Map::new(),
                        Value::Object(entries) => entries,
                        _ => {
                            return Err(serde::de::Error::custom(
                                "mcpResolvedServers requires an object",
                            ));
                        }
                    });
                }
                _ => {
                    // Ignore unrelated application credentials without rejecting
                    // keys owned by other Plugins.
                    let _ = map.next_value::<serde::de::IgnoredAny>()?;
                }
            }
        }
        Ok(Credentials {
            deferred: deferred.unwrap_or(false),
            file_servers: file_servers.unwrap_or_default(),
            resolved_servers: resolved_servers.unwrap_or_default(),
        })
    }
}

struct UniqueValue;

impl<'de> serde::de::DeserializeSeed<'de> for UniqueValue {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(UniqueValue)
    }
}

impl<'de> serde::de::Visitor<'de> for UniqueValue {
    type Value = Value;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON value with unique object keys")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(Value::Number(v.into()))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(Value::Number(v.into()))
    }

    fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Value, E> {
        serde_json::Number::from_f64(v)
            .map(Value::Number)
            .ok_or_else(|| E::custom("invalid JSON number"))
    }

    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.to_owned()))
    }

    fn visit_string<E>(self, v: String) -> Result<Value, E> {
        Ok(Value::String(v))
    }

    fn visit_none<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = seq.next_element_seed(UniqueValue)? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<Value, M::Error> {
        let mut object = serde_json::Map::new();
        while let Some((key, value)) =
            map.next_entry_seed(std::marker::PhantomData::<String>, UniqueValue)?
        {
            if object.insert(key, value).is_some() {
                return Err(serde::de::Error::custom(
                    "duplicate key in MCP configuration",
                ));
            }
        }
        Ok(Value::Object(object))
    }
}

impl Plugin for Mcp {
    const NAME: &'static str = "mcp";
    const VERSION: &'static str = env!("CARGO_PKG_VERSION");
    const PACKS: &'static [PackInfo] = &[PackInfo::new("runvil/mcp")
        .description("Use MCP tools, resources, prompts and completions from Lua. Offer selected tools to models.")
        .help(include_str!("../../../docs/plugin-mcp.md"))];

    fn load() -> Result<Self, Refusal> {
        Self::load_with("{}")
    }

    fn load_with(credentials: &str) -> Result<Self, Refusal> {
        let Credentials {
            deferred,
            file_servers: entries,
            resolved_servers: resolved_entries,
        } = Credentials::parse(credentials)?;
        if entries.len().saturating_add(resolved_entries.len()) > MAX_SERVERS {
            return Err(Refusal::new("too many MCP servers"));
        }
        if entries.is_empty() && resolved_entries.is_empty() {
            // Offline replay needs the recorded catalog, not an I/O runtime.
            return Ok(Self {
                servers: Arc::default(),
                thread: None,
            });
        }
        let vars = entry::Vars {
            env: &|k| std::env::var(k).ok(),
            home: std::env::home_dir().map(|p| p.to_string_lossy().into_owned()),
        };
        let mut destinations = BTreeSet::new();
        let mut parsed = BTreeMap::new();
        for (source, configs) in [
            (entry::Source::File(&vars), entries),
            (entry::Source::Resolved, resolved_entries),
        ] {
            for (name, config) in configs {
                if !valid_namespace(&name) {
                    return Err(Refusal::new("invalid MCP namespace"));
                }
                if parsed.contains_key(&name) {
                    return Err(Refusal::new("duplicate MCP namespace"));
                }
                let result = entry::parse(&config, source)
                    .and_then(|dest| Ok((dest.identity(), dest, Policy::parse(&config)?)));
                if let Ok((identity, _, _)) = &result
                    && !destinations.insert(identity.clone())
                {
                    return Err(Refusal::new("configure each MCP destination only once"));
                }
                parsed.insert(name, result);
            }
        }
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|_| Refusal::new("cannot start MCP runtime"))?;
        let handle = runtime.handle().clone();
        let (stop, wait) = tokio::sync::oneshot::channel();
        let thread = std::thread::Builder::new()
            .name("runvil-mcp".into())
            .spawn(move || {
                runtime.block_on(async {
                    let _ = wait.await;
                    // Let cancelled transports reap any local children before stopping I/O.
                    tokio::task::yield_now().await;
                });
            })
            .map_err(|_| Refusal::new("cannot start MCP runtime thread"))?;
        let mut connections = BTreeMap::new();
        for (name, result) in parsed {
            let (tx, state) = watch::channel(State::Starting);
            let start = Arc::new(tokio::sync::Notify::new());
            let (identity, policy, connection) = match result {
                Ok((identity, dest, policy)) => {
                    let gate = start.clone();
                    let namespace = name.clone();
                    let startup = policy.startup;
                    let connection = handle.spawn(async move {
                        gate.notified().await;
                        server::run(namespace, dest, startup, tx).await;
                    });
                    (identity, policy, Some(connection))
                }
                Err(reason) => {
                    tx.send_replace(State::Failed(reason.into()));
                    (String::new(), Policy::default(), None)
                }
            };
            connections.insert(
                name,
                Server {
                    start,
                    identity,
                    policy,
                    state,
                    connection,
                },
            );
        }
        Ok(Self {
            servers: Arc::new(Servers {
                connections,
                runtime: Some(handle),
                deferred,
            }),
            thread: Some((stop, thread)),
        })
    }

    fn attach_host(&self) -> Result<Option<Box<dyn PluginHost>>, Refusal> {
        self.attach_with("{}")
    }
    fn attach_with(&self, settings: &str) -> Result<Option<Box<dyn PluginHost>>, Refusal> {
        let value: Value =
            serde_json::from_str(settings).map_err(|_| Refusal::new("invalid MCP settings"))?;
        let settings = value
            .as_object()
            .ok_or_else(|| Refusal::new("MCP settings require an object"))?;
        let allowed: BTreeSet<String> = match settings.get("servers") {
            Some(names) => serde_json::from_value(names.clone())
                .map_err(|_| Refusal::new("expected a server list"))?,
            None => self.servers.connections.keys().cloned().collect(),
        };
        if !self.servers.connections.is_empty()
            && allowed
                .iter()
                .any(|k| !self.servers.connections.contains_key(k))
        {
            return Err(Refusal::new("unknown MCP server"));
        }
        Ok(Some(Box::new(Access {
            servers: self.servers.clone(),
            allowed,
            inherit_offline: settings.get("servers").is_none()
                && self.servers.connections.is_empty(),
        })))
    }
}

#[derive(Clone)]
struct Access {
    servers: Arc<Servers>,
    allowed: BTreeSet<String>,
    inherit_offline: bool,
}
impl PluginHost for Access {
    fn begin_run(&self) -> Result<Box<dyn PluginRun>, Refusal> {
        // Agent can attach a default Host before choosing a workspace. Only
        // the Host that runs should warm connections for its optional Pack.
        if !self.servers.deferred {
            self.start_selected();
        }
        Ok(Box::new(self.clone()))
    }
}
impl PluginRun for Access {
    fn new_pack(&self, _: &str) -> Result<Box<dyn Pack>, Refusal> {
        Ok(Box::new(Catalog {
            access: self.clone(),
            snapshot: Arc::default(),
        }))
    }
}

fn local_name(server: &str, name: &str) -> String {
    use sha2::{Digest, Sha256};
    fn simple(s: &str) -> bool {
        s.split('_').all(|w| {
            !w.is_empty()
                && w.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
    }
    if simple(server) && simple(name) && server.len() + name.len() + 2 <= 60 {
        return format!("{server}__{name}");
    }
    let hash = Sha256::digest(serde_json::to_vec(&(server, name)).unwrap_or_default());
    format!("x_{}", &hex(&hash)[..56])
}

struct Route {
    namespace: String,
    name: String,
    identity: String,
    tool: ToolInfo,
}
type Routes = BTreeMap<String, Route>;
// A local tool ID cannot contain '$'. Older journals consist only of route rows.
const PROFILES: &str = "$servers.v1";
// A server can publish resources or prompts without contributing a tool route.
const TARGETS: &str = "$targets.v1";
struct Catalog {
    access: Access,
    snapshot: Arc<OnceLock<RunCatalog>>,
}

fn invalid() -> Refusal {
    Refusal::new("invalid or unauthorized MCP catalog")
}

#[derive(Default)]
struct RunCatalog {
    routes: Routes,
    profiles: BTreeMap<String, Profile>,
    targets: BTreeMap<String, String>,
    helpers: Vec<ToolInfo>,
    bytes: usize,
}

impl RunCatalog {
    fn lookup(&self, server: &str, name: &str) -> Option<&Route> {
        self.routes
            .get(&local_name(server, name))
            .filter(|r| r.namespace == server && r.name == name)
    }

    fn has_helper(&self, name: &str) -> bool {
        self.helpers.iter().any(|helper| helper.name == name)
    }

    fn matches_helper_contract(actual: &ToolInfo, expected: &ToolInfo) -> bool {
        actual.name == expected.name
            && actual.pack.is_none()
            && actual.wire_name.is_none()
            && !actual.description.is_empty()
            && actual.description.len() <= runvil_plugin_sdk::sys::RV_MAX_TOOL_TEXT
            && actual
                .title
                .as_deref()
                .is_none_or(|t| t.len() <= runvil_plugin_sdk::sys::RV_MAX_TOOL_TEXT)
            && actual.input_schema == expected.input_schema
            && actual.output_schema == expected.output_schema
            && actual.read_only_hint == expected.read_only_hint
            && actual.destructive_hint == expected.destructive_hint
            && actual.idempotent_hint == expected.idempotent_hint
            && actual.open_world_hint == expected.open_world_hint
            && actual.structured_output == expected.structured_output
            && actual.survives_stop == expected.survives_stop
            && actual.observe_replay == expected.observe_replay
            && actual.describes_tools == expected.describes_tools
            && actual.model_only_call == expected.model_only_call
            && actual.changes_files == expected.changes_files
    }

    // Remote tools take priority at the catalog limits. On restore, match
    // helpers by contract (ignoring prose changes) and keep the recorded info.
    fn add_helpers(&mut self, recorded: Option<Vec<ToolInfo>>) -> Result<(), Refusal> {
        let mut definitions = Vec::new();
        if !self.routes.is_empty() {
            definitions.push(structured::definition());
        }
        if !self.targets.is_empty() {
            definitions.extend(script::definitions());
            if !self.routes.is_empty() && self.profiles.values().any(Profile::tasks) {
                definitions.push(structured::task_definition());
            }
        }
        let mut remaining = match recorded {
            Some(tools) => {
                let mut map = BTreeMap::new();
                for tool in tools {
                    if map.insert(tool.name.clone(), tool).is_some() {
                        return Err(invalid());
                    }
                }
                Some(map)
            }
            None => None,
        };
        for definition in definitions {
            let chosen = match &mut remaining {
                Some(tools) => {
                    let Some(tool) = tools.remove(&definition.name) else {
                        continue;
                    };
                    if !Self::matches_helper_contract(&tool, &definition) {
                        return Err(invalid());
                    }
                    tool
                }
                None => definition,
            };
            let size = serde_json::to_vec(&chosen).map_err(|_| invalid())?.len();
            if size > runvil_plugin_sdk::sys::RV_MAX_TOOL_JSON - 128 {
                return Err(invalid());
            }
            if self.routes.len() + self.helpers.len() < MAX_RUN_TOOLS
                && self.bytes + size <= MAX_RUN_BYTES
            {
                self.bytes += size;
                self.helpers.push(chosen);
            } else if remaining.is_some() {
                return Err(invalid());
            }
        }
        if remaining.is_some_and(|tools| !tools.is_empty()) {
            return Err(invalid());
        }
        Ok(())
    }

    fn metadata(&self) -> Result<Value, Refusal> {
        let mut rows: serde_json::Map<_, _> = self
            .routes
            .iter()
            .map(|(key, r)| (key.clone(), json!([r.namespace, r.name, r.identity])))
            .collect();
        if !self.profiles.is_empty() {
            rows.insert(PROFILES.into(), json!(self.profiles));
        }
        if !self.targets.is_empty() {
            rows.insert(TARGETS.into(), json!(self.targets));
        }
        let metadata = Value::Object(rows);
        if serde_json::to_vec(&metadata).map_err(|_| invalid())?.len() > MAX_RUN_BYTES {
            return Err(Refusal::new("MCP route metadata exceeds 8 MiB"));
        }
        Ok(metadata)
    }

    fn insert(
        &mut self,
        namespace: &str,
        identity: &str,
        mut tool: ToolInfo,
    ) -> Result<(), Refusal> {
        let local = local_name(namespace, &tool.name);
        let name = std::mem::replace(&mut tool.name, local.clone());
        tool.pack = None;
        self.bytes += serde_json::to_vec(&tool).map_err(|_| invalid())?.len();
        if self.bytes > MAX_RUN_BYTES || self.routes.len() >= MAX_RUN_TOOLS {
            return Err(Refusal::new("MCP catalog exceeds 8 MiB or 4096 tools"));
        }
        let route = Route {
            namespace: namespace.to_owned(),
            name,
            identity: identity.to_owned(),
            tool,
        };
        if self.routes.insert(local, route).is_some() {
            return Err(invalid());
        }
        Ok(())
    }
}

impl Access {
    fn start_selected(&self) {
        for server in self
            .allowed
            .iter()
            .filter_map(|k| self.servers.connections.get(k))
        {
            server.start.notify_one();
        }
    }

    async fn snapshot(&self, required: bool) -> Result<RunCatalog, Refusal> {
        if self.servers.deferred {
            self.start_selected();
        }
        let selected = self
            .allowed
            .iter()
            .filter_map(|k| self.servers.connections.get(k));
        futures_util::future::join_all(selected.clone().map(|s| s.prepare(required))).await;
        if required {
            // A different server may still have been starting when the first
            // one changed. Allow one shared catch-up, not an unbounded loop.
            let invalidated = selected.filter(
                |s| matches!(&*s.state.borrow(), State::Ready(ready) if ready.invalidated()),
            );
            futures_util::future::join_all(invalidated.map(|s| s.prepare(true))).await;
        }
        let mut catalog = RunCatalog::default();
        let mut failed = Vec::new();
        for namespace in &self.allowed {
            let Some(server) = self.servers.connections.get(namespace) else {
                continue;
            };
            let value = server.state.borrow();
            let ready = match &*value {
                State::Ready(ready) if required && ready.invalidated() => {
                    failed.push(format!(
                        "{namespace}: MCP tool listing changed during startup"
                    ));
                    continue;
                }
                State::Ready(ready) if !value.pending() => ready,
                State::Failed(reason) => {
                    failed.push(format!("{namespace}: {reason}"));
                    continue;
                }
                State::Starting | State::Ready(_) => continue,
            };
            ready.mark_used();
            let info = ready.peer.peer_info().ok_or_else(invalid)?;
            catalog
                .profiles
                .insert(namespace.clone(), Profile::new(&info, ready.catalog.len()));
            catalog
                .targets
                .insert(namespace.clone(), server.identity.clone());
            for original in ready.catalog.values() {
                catalog.insert(namespace, &server.identity, (**original).clone())?;
            }
        }
        if required && !failed.is_empty() && failed.len() == self.allowed.len() {
            return Err(Refusal::new(failed.join(", ")));
        }
        catalog.add_helpers(None)?;
        Ok(catalog)
    }

    fn restore(&self, tools: Vec<ToolInfo>, metadata: &Value) -> Result<RunCatalog, Refusal> {
        let mut catalog = RunCatalog::default();
        let mut listings = BTreeMap::new();
        let profiles = metadata.get(PROFILES);
        if tools.len() > MAX_RUN_TOOLS {
            return Err(invalid());
        }
        if let Some(targets) = metadata.get(TARGETS) {
            let targets = targets.as_object().ok_or_else(invalid)?;
            if profiles.is_none() || targets.is_empty() || targets.len() > MAX_SERVERS {
                return Err(invalid());
            }
            let mut identities = BTreeSet::new();
            for (namespace, value) in targets {
                let identity = value.as_str().ok_or_else(invalid)?;
                self.validate_target(namespace, identity)?;
                if !identities.insert(identity) {
                    return Err(invalid());
                }
                catalog
                    .targets
                    .insert(namespace.clone(), identity.to_owned());
                listings.insert(namespace, (identity, server::ListingBudget::default()));
            }
        }
        let (helpers, tools): (Vec<_>, Vec<_>) = tools
            .into_iter()
            .partition(|t| structured::is_helper(&t.name) || script::is_helper(&t.name));
        if metadata.as_object().ok_or_else(invalid)?.len()
            != tools.len()
                + usize::from(profiles.is_some())
                + usize::from(!catalog.targets.is_empty())
        {
            return Err(invalid());
        }
        for mut tool in tools {
            let Some(
                [
                    Value::String(namespace),
                    Value::String(name),
                    Value::String(identity),
                ],
            ) = metadata[&tool.name].as_array().map(Vec::as_slice)
            else {
                return Err(invalid());
            };
            self.validate_target(namespace, identity)?;
            if (!catalog.targets.is_empty() && !catalog.targets.contains_key(namespace))
                || tool.survives_stop
                || tool.structured_output
                || tool.observe_replay
                || tool.describes_tools
                || tool.model_only_call
                || tool.changes_files
                || tool.wire_name.is_some()
                || tool.pack.is_some()
            {
                return Err(invalid());
            }
            let (expected, budget) = listings
                .entry(namespace)
                .or_insert_with(|| (identity.as_str(), server::ListingBudget::default()));
            if *expected != identity.as_str() {
                return Err(invalid());
            }
            // Measure the original listing before replacing long names with local IDs.
            let key = std::mem::replace(&mut tool.name, name.clone());
            tool.pack = Some(namespace.clone());
            budget.accept(&tool).map_err(|_| invalid())?;
            if key != local_name(namespace, name) {
                return Err(invalid());
            }
            catalog.insert(namespace, identity, tool)?;
        }
        if listings.len() > MAX_SERVERS {
            return Err(invalid());
        }
        if let Some(rows) = profiles {
            let rows = rows.as_object().ok_or_else(invalid)?;
            if rows.is_empty() || rows.len() != listings.len() {
                return Err(invalid());
            }
            for (namespace, (_, budget)) in listings {
                let row = rows.get(namespace).ok_or_else(invalid)?;
                let profile: Profile =
                    serde_json::from_value(row.clone()).map_err(|_| invalid())?;
                if !profile.valid(budget.count) {
                    return Err(invalid());
                }
                catalog.profiles.insert(namespace.clone(), profile);
            }
        }
        catalog.add_helpers(Some(helpers))?;
        Ok(catalog)
    }

    fn validate_target(&self, namespace: &str, identity: &str) -> Result<(), Refusal> {
        if !valid_namespace(namespace)
            || identity.len() != 64
            || !identity.bytes().all(|byte| byte.is_ascii_hexdigit())
            || (!self.inherit_offline && !self.allowed.contains(namespace))
        {
            return Err(invalid());
        }
        Ok(())
    }

    async fn dispatch(
        &self,
        namespace: &str,
        identity: &str,
        check: impl FnOnce(&server::Ready) -> bool,
    ) -> Result<server::Dispatch, ToolError> {
        let server = self
            .servers
            .connections
            .get(namespace)
            .ok_or_else(unavailable)?;
        if !self.allowed.contains(namespace) || server.identity != identity {
            return Err(unavailable());
        }
        // Queue before borrowing the peer. It may be replaced while waiting.
        let permit = server.policy.admit().await?;
        let mut rx = server.state.clone();
        if matches!(*rx.borrow(), State::Starting) {
            server.start.notify_one();
        }
        let state = rx
            .wait_for(|state| !state.pending())
            .await
            .map_err(|_| unavailable())?;
        let State::Ready(ready) = &*state else {
            return Err(unavailable());
        };
        if !check(ready) {
            return Err(unavailable());
        }
        Ok(server::Dispatch {
            runtime: self.servers.runtime.clone().ok_or_else(unavailable)?,
            peer: ready.peer.clone(),
            permit,
        })
    }
}

fn unavailable() -> ToolError {
    ToolError::new(
        ToolErrorKind::Transport,
        "MCP server or tool changed. Start a new run.",
    )
}

impl Pack for Catalog {
    fn prepare(&self, mode: Preparation) -> Option<BoxFuture<'static, Result<Value, Refusal>>> {
        let access = self.access.clone();
        let target = self.snapshot.clone();
        Some(Box::pin(async move {
            let snapshot = match mode {
                Preparation::Restore { tools, metadata } => access.restore(tools, &metadata)?,
                other => {
                    access
                        .snapshot(matches!(other, Preparation::Required))
                        .await?
                }
            };
            let metadata = snapshot.metadata()?;
            target.set(snapshot).map_err(|_| invalid())?;
            Ok(metadata)
        }))
    }

    // Keep MCP resource discovery and reads Lua-only, out of both static and
    // dynamic model offers. Servers may omit sizes, and MCP has no standard
    // range reads. Let the script decide what to fetch and how much to pass
    // to the model.
    fn tools(&self) -> Vec<ToolInfo> {
        self.snapshot
            .get()
            .into_iter()
            .flat_map(|s| s.routes.values().map(|r| &r.tool).chain(s.helpers.iter()))
            .cloned()
            .collect()
    }
    fn render(
        &self,
        _: &RenderContext<'_>,
        mut offered: Vec<ToolInfo>,
    ) -> Result<Vec<ToolInfo>, Refusal> {
        // Only remote tool routes are eligible, even in whole-Pack offers.
        let snapshot = self.snapshot.get().ok_or_else(invalid)?;
        offered.retain(|tool| snapshot.routes.contains_key(&tool.name));
        Ok(offered)
    }
    fn open<'a>(&self, lua: &LuaPrelude<'a>, env: LuaValue<'a>, id: &str) -> Result<(), LuaError> {
        prelude::install(lua, env, id, self.snapshot.clone())
    }
    fn call<'a>(&'a self, call: ToolCall<'a>) -> BoxFuture<'a, Result<ToolOutput, ToolError>> {
        Box::pin(async move {
            let snapshot = self.snapshot.get().ok_or_else(unavailable)?;
            if script::is_helper(call.tool()) {
                if !matches!(call.caller(), Caller::Script) || !snapshot.has_helper(call.tool()) {
                    return Err(ToolError::new(
                        ToolErrorKind::Backend,
                        "this MCP operation requires Lua",
                    ));
                }
                return script::call(&self.access, snapshot, call.tool(), call.arguments())
                    .await
                    .map(ToolOutput::untrusted);
            }
            let task = call.tool() == structured::TASK;
            let (route, args, format) = if structured::is_helper(call.tool()) {
                let (route, args) =
                    structured::resolve(snapshot, call.caller(), call.tool(), call.arguments())?;
                let format = if task {
                    server::Format::Task
                } else {
                    server::Format::Structured
                };
                (route, args, format)
            } else {
                let route = snapshot.routes.get(call.tool()).ok_or_else(unavailable)?;
                let args = serde_json::from_str(call.arguments()).map_err(|_| {
                    ToolError::new(
                        ToolErrorKind::InvalidArguments,
                        "expected a JSON argument object",
                    )
                })?;
                (route, args, server::Format::Text)
            };
            let dispatch = self
                .access
                .dispatch(&route.namespace, &route.identity, |ready| {
                    if task
                        && !ready
                            .peer
                            .peer_info()
                            .is_some_and(|info| profile::supports_tasks(&info))
                    {
                        return false;
                    }
                    ready
                        .catalog
                        .get(&route.name)
                        .is_some_and(|info| info.input_schema == route.tool.input_schema)
                })
                .await?;
            dispatch
                .call(route.name.clone(), args, format)
                .await
                .map(ToolOutput::untrusted)
        })
    }
}

#[cfg(test)]
mod tests;
