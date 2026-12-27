//! Application-scoped MCP connections, Host permissions and frozen run catalogs.

mod entry;
mod prelude;
mod profile;
mod server;
mod structured;

use profile::Profile;
use runvil_plugin_sdk::{
    BoxFuture, LuaError, LuaPrelude, LuaValue, Pack, PackInfo, Plugin, PluginHost, PluginRun,
    Preparation, Refusal, RenderContext, ToolCall, ToolError, ToolErrorKind, ToolInfo, ToolOutput,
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

impl Plugin for Mcp {
    const NAME: &'static str = "mcp";
    const VERSION: &'static str = env!("CARGO_PKG_VERSION");
    const PACKS: &'static [PackInfo] = &[PackInfo::new("runvil/mcp")
        .description("Call permitted MCP servers and promote individual tools or whole namespaces")
        .help(include_str!("../../../docs/plugin-mcp.md"))];

    fn load() -> Result<Self, Refusal> {
        Self::load_with("{}")
    }

    fn load_with(credentials: &str) -> Result<Self, Refusal> {
        let mut document: Value = serde_json::from_str(credentials)
            .map_err(|_| Refusal::new("invalid application configuration"))?;
        let deferred = document.get("mcpDeferred") == Some(&Value::Bool(true));
        let entries = match document.get_mut("mcpServers").map(Value::take) {
            None | Some(Value::Null) => Default::default(),
            Some(Value::Object(entries)) => entries,
            _ => return Err(Refusal::new("mcpServers requires an object")),
        };
        let resolved_entries = match document.get_mut("mcpResolvedServers").map(Value::take) {
            None | Some(Value::Null) => Default::default(),
            Some(Value::Object(entries)) => entries,
            _ => return Err(Refusal::new("mcpResolvedServers requires an object")),
        };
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
                if name.is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
                    return Err(Refusal::new("invalid MCP namespace"));
                }
                if parsed.contains_key(&name) {
                    return Err(Refusal::new("duplicate MCP namespace"));
                }
                let result = entry::parse(&config, source).map(|dest| (dest.identity(), dest));
                if let Ok((identity, _)) = &result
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
            let (identity, connection) = match result {
                Ok((identity, dest)) => {
                    let gate = start.clone();
                    let namespace = name.clone();
                    let connection = handle.spawn(async move {
                        gate.notified().await;
                        server::run(namespace, dest, server::STARTUP_DEADLINE, tx).await;
                    });
                    (identity, Some(connection))
                }
                Err(reason) => {
                    tx.send_replace(State::Failed(reason.into()));
                    (String::new(), None)
                }
            };
            connections.insert(
                name,
                Server {
                    start,
                    identity,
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
        let settings: Value =
            serde_json::from_str(settings).map_err(|_| Refusal::new("invalid MCP settings"))?;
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
    structured: Option<ToolInfo>,
    bytes: usize,
}

impl RunCatalog {
    fn lookup(&self, server: &str, name: &str) -> Option<&Route> {
        self.routes
            .get(&local_name(server, name))
            .filter(|r| r.namespace == server && r.name == name)
    }

    // Keep every previously valid catalog usable, including a full one.
    fn add_structured(&mut self) -> Result<(), Refusal> {
        if self.routes.is_empty() || self.routes.len() >= MAX_RUN_TOOLS {
            return Ok(());
        }
        let helper = structured::definition();
        if self.bytes + serde_json::to_vec(&helper).map_err(|_| invalid())?.len() <= MAX_RUN_BYTES {
            self.structured = Some(helper);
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
            if !ready.catalog.is_empty() {
                let info = ready.peer.peer_info().ok_or_else(invalid)?;
                catalog
                    .profiles
                    .insert(namespace.clone(), Profile::new(&info, ready.catalog.len()));
            }
            for original in ready.catalog.values() {
                catalog.insert(namespace, &server.identity, (**original).clone())?;
            }
        }
        if required && !failed.is_empty() && failed.len() == self.allowed.len() {
            return Err(Refusal::new(failed.join(", ")));
        }
        catalog.add_structured()?;
        Ok(catalog)
    }

    fn restore(&self, mut tools: Vec<ToolInfo>, metadata: &Value) -> Result<RunCatalog, Refusal> {
        let mut catalog = RunCatalog::default();
        let mut listings = BTreeMap::new();
        let profiles = metadata.get(PROFILES);
        let helper = tools
            .iter()
            .position(|t| t.name == structured::NAME)
            .map(|i| tools.remove(i));
        if tools.len() > MAX_RUN_TOOLS
            || metadata.as_object().ok_or_else(invalid)?.len()
                != tools.len() + usize::from(profiles.is_some())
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
            if namespace.is_empty()
                || namespace.len() > 256
                || namespace.chars().any(char::is_control)
                || identity.len() != 64
                || !identity.bytes().all(|byte| byte.is_ascii_hexdigit())
                || tool.survives_stop
                || tool.structured_output
                || tool.observe_replay
                || tool.describes_tools
                || tool.model_only_call
                || tool.changes_files
                || tool.wire_name.is_some()
                || (!self.inherit_offline && !self.allowed.contains(namespace))
                || tool.pack.is_some()
            {
                return Err(invalid());
            }
            let (expected, budget) = listings
                .entry(namespace)
                .or_insert_with(|| (identity, server::ListingBudget::default()));
            if *expected != identity {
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
        // Restore the exact tool set. Older journals predate the script helper.
        if helper.is_some() {
            catalog.add_structured()?;
            if helper != catalog.structured {
                return Err(invalid());
            }
        }
        Ok(catalog)
    }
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
            .flat_map(|s| {
                s.routes
                    .values()
                    .map(|r| &r.tool)
                    .chain(s.structured.iter())
            })
            .cloned()
            .collect()
    }
    fn render(
        &self,
        _: &RenderContext<'_>,
        mut offered: Vec<ToolInfo>,
    ) -> Result<Vec<ToolInfo>, Refusal> {
        // Whole-Pack offers must never expose a second path to remote tools.
        offered.retain(|tool| tool.name != structured::NAME);
        Ok(offered)
    }
    fn open<'a>(&self, lua: &LuaPrelude<'a>, env: LuaValue<'a>, id: &str) -> Result<(), LuaError> {
        prelude::install(lua, env, id, self.snapshot.clone())
    }
    fn call<'a>(&'a self, call: ToolCall<'a>) -> BoxFuture<'a, Result<ToolOutput, ToolError>> {
        Box::pin(async move {
            let unavailable = || {
                ToolError::new(
                    ToolErrorKind::Transport,
                    "MCP server or tool changed. Start a new run.",
                )
            };
            let snapshot = self.snapshot.get().ok_or_else(unavailable)?;
            let (route, args, format) = if call.tool() == structured::NAME {
                let (route, args) = structured::resolve(snapshot, call.caller(), call.arguments())?;
                (route, args, server::Format::Structured)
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
            let server = self
                .access
                .servers
                .connections
                .get(&route.namespace)
                .ok_or_else(unavailable)?;
            if !self.access.allowed.contains(&route.namespace) || server.identity != route.identity
            {
                return Err(unavailable());
            }
            let peer = {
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
                let info = ready.catalog.get(&route.name).ok_or_else(unavailable)?;
                if info.input_schema != route.tool.input_schema {
                    return Err(unavailable());
                }
                ready.peer.clone()
            };
            let runtime = self
                .access
                .servers
                .runtime
                .as_ref()
                .ok_or_else(unavailable)?;
            server::call(runtime, peer, route.name.clone(), args, format)
                .await
                .map(ToolOutput::untrusted)
        })
    }
}

#[cfg(test)]
mod tests;
