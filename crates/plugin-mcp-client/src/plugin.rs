//! Application-scoped MCP Plugin lifetime, `runvil/mcp` resource parsing,
//! Host/Run delta ownership, and idle grace reaper.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use runvil_plugin_sdk::{PackInfo, Plugin, PluginHost, PluginRun, Refusal};
use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::{Deserializer, Map, Number, Value};
use tokio::runtime::{Builder, Handle};
use tokio::sync::{Notify, oneshot};

use crate::cache::{Clock, ConnKey, OwnerId, Pool, RealClock};
use crate::catalog::{self, Access};
use crate::entry::{self, Destination};
use crate::policy::Policy;
use crate::server::Servers;

/// Resource key read from `RvCall::resources`.
pub(crate) const MCP_RESOURCE: &str = "runvil/mcp";

struct RuntimeOwner {
    handle: Handle,
    stop: Option<(oneshot::Sender<()>, JoinHandle<()>)>,
    reaper_stop: Arc<Notify>,
}

impl RuntimeOwner {
    fn start(pool: Arc<Pool>) -> Result<Self, Refusal> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|_| Refusal::new("cannot start MCP runtime"))?;
        let handle = runtime.handle().clone();
        let (stop, wait) = oneshot::channel();
        let reaper_stop = Arc::new(Notify::new());
        let reaper_exit = Arc::clone(&reaper_stop);
        let thread = std::thread::Builder::new()
            .name("runvil-mcp".into())
            .spawn(move || {
                runtime.block_on(async move {
                    let reaper = tokio::spawn(reaper_loop(pool, reaper_exit));
                    let _ = wait.await;
                    reaper.abort();
                    // Let cancelled transports reap any local children before stopping I/O.
                    tokio::task::yield_now().await;
                });
            })
            .map_err(|_| Refusal::new("cannot start MCP runtime thread"))?;
        Ok(Self {
            handle,
            stop: Some((stop, thread)),
            reaper_stop,
        })
    }
}

impl Drop for RuntimeOwner {
    fn drop(&mut self) {
        self.reaper_stop.notify_one();
        if let Some((stop, thread)) = self.stop.take() {
            let _ = stop.send(());
            let _ = thread.join();
        }
    }
}

async fn reaper_loop(pool: Arc<Pool>, stop: Arc<Notify>) {
    let wake = Arc::clone(pool.reaper_wake());
    loop {
        let (next, aborts) = pool.reap_due();
        for abort in aborts {
            abort.abort();
        }
        match next {
            Some(deadline) => {
                let now = pool.clock().now();
                let wait = deadline.saturating_sub(now);
                tokio::select! {
                    () = tokio::time::sleep(wait.max(Duration::from_millis(1))) => {}
                    () = wake.notified() => {}
                    () = stop.notified() => return,
                }
            }
            None => {
                tokio::select! {
                    () = wake.notified() => {}
                    () = stop.notified() => return,
                }
            }
        }
    }
}

/// Shared runtime slot owned by `Mcp` and released cleanly on unload.
struct RuntimeSlot {
    pool: Arc<Pool>,
    runtime: OnceLock<RuntimeOwner>,
    init: Mutex<()>,
}

impl RuntimeSlot {
    fn new(pool: Arc<Pool>) -> Self {
        Self {
            pool,
            runtime: OnceLock::new(),
            init: Mutex::new(()),
        }
    }

    #[cfg(test)]
    fn has_thread(&self) -> bool {
        self.runtime.get().is_some()
    }

    fn ensure(&self) -> Result<Handle, Refusal> {
        if let Some(rt) = self.runtime.get() {
            return Ok(rt.handle.clone());
        }
        let _guard = self.init.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(rt) = self.runtime.get() {
            return Ok(rt.handle.clone());
        }
        let rt = RuntimeOwner::start(Arc::clone(&self.pool))?;
        let handle = rt.handle.clone();
        let _ = self.runtime.set(rt);
        Ok(handle)
    }
}

/// Loaded MCP Plugin for one application.
///
/// Without startup configuration, live preparation starts empty and pins zero
/// catalog slots permanently. Hosts can supply server definitions later
/// through `HostResources` under `runvil/mcp`.
pub struct Mcp {
    pub(crate) pool: Arc<Pool>,
    pub(crate) servers: Arc<Servers>,
    runtime: Arc<RuntimeSlot>,
}

impl Mcp {
    #[cfg(test)]
    pub(crate) fn has_thread(&self) -> bool {
        self.runtime.has_thread()
    }

    pub(crate) fn load_with_clock(resources: &str, clock: Arc<dyn Clock>) -> Result<Self, Refusal> {
        let config = Config::parse(resources)?;
        let pinned: BTreeSet<String> = config.configured_names().collect();
        let pool = Arc::new(Pool::new(clock, pinned));
        let runtime = Arc::new(RuntimeSlot::new(Arc::clone(&pool)));
        let has_servers = !config.file_servers.is_empty() || !config.resolved_servers.is_empty();
        let handle = if has_servers {
            Some(runtime.ensure()?)
        } else {
            None
        };
        let parsed = config.resolve_entries()?;
        let servers = Arc::new(Servers::new(Arc::clone(&pool), handle, config.receipt_dir));
        if !config.deferred {
            for (_, res) in parsed {
                if let Ok((key, dest, policy)) = res {
                    // Warm with zero owners so idle grace starts immediately.
                    servers.ensure_server(key, dest, policy, true);
                }
            }
        }
        Ok(Self {
            pool,
            servers,
            runtime,
        })
    }

    fn ensure_runtime(&self) -> Result<Handle, Refusal> {
        self.runtime.ensure()
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        // Stop every connection task and join the runtime thread before unload
        // because a dynamic library may be unmapped right after drop returns.
        self.servers.abort_all();
    }
}

/// Shared Host-level handle keeping this Host's interest counts registered.
pub(crate) struct HostState {
    pub(crate) owner_id: OwnerId,
    pub(crate) pool: Arc<Pool>,
    pub(crate) servers: Arc<Servers>,
    pub(crate) runtime_init: Arc<dyn Fn() -> Result<Handle, Refusal> + Send + Sync>,
    pub(crate) task_scope: Option<String>,
    pub(crate) allowed: BTreeSet<String>,
    pub(crate) inherit_offline: bool,
}

impl Drop for HostState {
    fn drop(&mut self) {
        self.pool.release_owner(self.owner_id);
    }
}

struct HostHandle(Arc<HostState>);

impl PluginHost for HostHandle {
    fn begin_run(&self, resources: &str) -> Result<Box<dyn PluginRun>, Refusal> {
        let config = Config::parse(resources)?;
        let owner_id = self.0.pool.register_owner(Some(self.0.owner_id));
        let run_state = Arc::new(RunState {
            owner_id,
            host: Arc::clone(&self.0),
            seq: std::sync::atomic::AtomicU64::new(1),
        });
        // Apply initial run interest delta only when this run supplies entries.
        if config.present {
            let parsed = config.resolve_entries()?;
            let mut desired = BTreeMap::new();
            let mut to_start = Vec::new();
            for (ns, res) in parsed {
                if let Ok((key, dest, policy)) = res {
                    desired.insert(ns, key.clone());
                    to_start.push((key, dest, policy));
                }
            }
            if !to_start.is_empty() {
                let handle = (self.0.runtime_init)()?;
                self.0.servers.set_runtime(handle);
            }
            self.0.pool.update_owner(owner_id, 1, desired);
            if !config.deferred {
                for (key, dest, policy) in to_start {
                    self.0.servers.ensure_server(key, dest, policy, true);
                }
            }
        }
        Ok(Box::new(RunHandle(run_state)))
    }
}

pub(crate) struct RunState {
    pub(crate) owner_id: OwnerId,
    pub(crate) host: Arc<HostState>,
    pub(crate) seq: std::sync::atomic::AtomicU64,
}

impl Drop for RunState {
    fn drop(&mut self) {
        self.host.pool.release_owner(self.owner_id);
    }
}

struct RunHandle(Arc<RunState>);

impl PluginRun for RunHandle {
    fn new_pack(
        &self,
        _: &str,
        _resources: &str,
    ) -> Result<Box<dyn runvil_plugin_sdk::Pack>, Refusal> {
        let access = Access {
            run: Arc::clone(&self.0),
            pool: Arc::clone(&self.0.host.pool),
            servers: Arc::clone(&self.0.host.servers),
            task_scope: self.0.host.task_scope.clone(),
            allowed: self.0.host.allowed.clone(),
            inherit_offline: self.0.host.inherit_offline,
        };
        Ok(Box::new(catalog::Catalog::new(access)))
    }
}

impl Plugin for Mcp {
    const NAME: &'static str = "mcp";
    const VERSION: &'static str = env!("CARGO_PKG_VERSION");
    const PACKS: &'static [PackInfo] = &[PackInfo::new("runvil/mcp")
        .description(
            "Use MCP tools, resources, prompts and completions from Lua. Offer selected tools to models.",
        )
        .help(include_str!("../../../docs/plugin-mcp.md"))];

    fn load(resources: &str) -> Result<Self, Refusal> {
        Self::load_with_clock(resources, Arc::new(RealClock::new()))
    }

    fn attach_host(&self, resources: &str) -> Result<Option<Box<dyn PluginHost>>, Refusal> {
        let config = Config::parse(resources)?;
        let parsed = config.resolve_entries()?;
        let allowed = config.effective_allowed()?;
        let owner_id = self.pool.register_owner(None);
        let mut desired = BTreeMap::new();
        let mut to_start = Vec::new();
        for (ns, res) in parsed {
            if let Ok((key, dest, policy)) = res {
                desired.insert(ns, key.clone());
                to_start.push((key, dest, policy));
            }
        }
        if !to_start.is_empty() {
            let handle = self.ensure_runtime()?;
            self.servers.set_runtime(handle);
        }
        let slot = Arc::clone(&self.runtime);
        let init_fn: Arc<dyn Fn() -> Result<Handle, Refusal> + Send + Sync> =
            Arc::new(move || slot.ensure());
        let inherit_offline = config.allowed.is_none() && desired.is_empty();
        self.pool.update_owner(owner_id, 1, desired);
        if !config.deferred {
            for (key, dest, policy) in to_start {
                self.servers.ensure_server(key, dest, policy, true);
            }
        }
        Ok(Some(Box::new(HostHandle(Arc::new(HostState {
            owner_id,
            pool: Arc::clone(&self.pool),
            servers: Arc::clone(&self.servers),
            runtime_init: init_fn,
            task_scope: config.task_scope,
            allowed,
            inherit_offline,
        })))))
    }
}

/// Parsed `runvil/mcp` resource object.
#[derive(Default)]
pub(crate) struct Config {
    pub(crate) present: bool,
    pub(crate) deferred: bool,
    pub(crate) receipt_dir: Option<PathBuf>,
    pub(crate) task_scope: Option<String>,
    pub(crate) file_servers: Map<String, Value>,
    pub(crate) resolved_servers: Map<String, Value>,
    pub(crate) allowed: Option<BTreeSet<String>>,
}

pub(crate) type ResolvedEntries =
    BTreeMap<String, Result<(ConnKey, Destination, Policy), &'static str>>;

impl Config {
    pub(crate) fn parse(raw: &str) -> Result<Self, Refusal> {
        let mut reason = None;
        let mut deserializer = Deserializer::from_str(raw);
        let parsed = RootSeed { err: &mut reason }.deserialize(&mut deserializer);
        if parsed.is_ok()
            && deserializer.end().is_ok()
            && let Ok(config) = parsed
        {
            return Ok(config);
        }
        Err(Refusal::new(
            reason.unwrap_or("invalid runvil/mcp configuration"),
        ))
    }

    pub(crate) fn configured_names(&self) -> impl Iterator<Item = String> + '_ {
        self.file_servers
            .keys()
            .chain(self.resolved_servers.keys())
            .cloned()
    }

    pub(crate) fn effective_allowed(&self) -> Result<BTreeSet<String>, Refusal> {
        let configured: BTreeSet<String> = self.configured_names().collect();
        match &self.allowed {
            None => Ok(configured),
            Some(list) => {
                for name in list {
                    if !catalog::valid_namespace(name)
                        || (!configured.is_empty() && !configured.contains(name))
                    {
                        return Err(Refusal::new("unknown MCP server"));
                    }
                }
                Ok(list.clone())
            }
        }
    }

    /// Parses every server entry into `(ConnKey, Destination, Policy)` or a
    /// secret-free per-server refusal message.
    pub(crate) fn resolve_entries(&self) -> Result<ResolvedEntries, Refusal> {
        if self
            .file_servers
            .len()
            .saturating_add(self.resolved_servers.len())
            > catalog::MAX_SERVERS
        {
            return Err(Refusal::new("too many MCP servers"));
        }
        let vars = entry::Vars {
            env: &|k| std::env::var(k).ok(),
            home: std::env::home_dir().map(|p| p.to_string_lossy().into_owned()),
        };
        let mut destinations = BTreeSet::new();
        let mut parsed = BTreeMap::new();
        for (source, configs) in [
            (entry::Source::File(&vars), &self.file_servers),
            (entry::Source::Resolved, &self.resolved_servers),
        ] {
            for (name, config) in configs {
                if !catalog::valid_namespace(name) {
                    return Err(Refusal::new("invalid MCP namespace"));
                }
                if parsed.contains_key(name) {
                    return Err(Refusal::new("duplicate MCP namespace"));
                }
                let result = entry::parse(config, source).and_then(|dest| {
                    let policy = Policy::parse(config)?;
                    let fp = dest.config_fingerprint(&policy);
                    let id = dest.identity();
                    Ok((
                        id,
                        ConnKey {
                            namespace: name.clone(),
                            fingerprint: fp,
                        },
                        dest,
                        policy,
                    ))
                });
                let stored = match result {
                    Ok((identity, key, dest, policy)) => {
                        if !destinations.insert(identity) {
                            return Err(Refusal::new("configure each MCP destination only once"));
                        }
                        Ok((key, dest, policy))
                    }
                    Err(msg) => Err(msg),
                };
                parsed.insert(name.clone(), stored);
            }
        }
        Ok(parsed)
    }
}

struct RootSeed<'a> {
    err: &'a mut Option<&'static str>,
}

impl<'de> DeserializeSeed<'de> for RootSeed<'_> {
    type Value = Config;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_map(RootVisitor { err: self.err })
    }
}

struct RootVisitor<'a> {
    err: &'a mut Option<&'static str>,
}

impl<'de> Visitor<'de> for RootVisitor<'_> {
    type Value = Config;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Host resources object")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut config = None;
        while let Some(key) = map.next_key::<String>()? {
            if key == MCP_RESOURCE {
                if config.is_some() {
                    *self.err = Some("duplicate runvil/mcp entry");
                    return Err(serde::de::Error::custom("duplicate runvil/mcp entry"));
                }
                let mut parsed = map.next_value_seed(McpSeed { err: self.err })?;
                parsed.present = true;
                config = Some(parsed);
            } else {
                let _ = map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(config.unwrap_or_default())
    }
}

struct McpSeed<'a> {
    err: &'a mut Option<&'static str>,
}

impl<'de> DeserializeSeed<'de> for McpSeed<'_> {
    type Value = Config;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_map(McpVisitor { err: self.err })
    }
}

struct McpVisitor<'a> {
    err: &'a mut Option<&'static str>,
}

impl McpVisitor<'_> {
    fn fail<E: serde::de::Error>(&mut self, message: &'static str) -> E {
        *self.err = Some(message);
        E::custom(message)
    }

    fn take_server_map<'de, M: MapAccess<'de>>(
        &mut self,
        map: &mut M,
        slot: &mut Option<Map<String, Value>>,
        duplicate_msg: &'static str,
        type_msg: &'static str,
    ) -> Result<(), M::Error> {
        if slot.is_some() {
            return Err(self.fail(duplicate_msg));
        }
        let value = map.next_value_seed(UniqueValue { err: self.err })?;
        *slot = Some(match value {
            Value::Null => Map::new(),
            Value::Object(entries) => entries,
            _ => return Err(self.fail(type_msg)),
        });
        Ok(())
    }
}

impl<'de> Visitor<'de> for McpVisitor<'_> {
    type Value = Config;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("runvil/mcp object")
    }

    fn visit_map<M: MapAccess<'de>>(mut self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut deferred = None;
        let mut receipt_dir = None;
        let mut task_scope = None;
        let mut file_servers = None;
        let mut resolved_servers = None;
        let mut allowed = None;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "taskDirectory" => {
                    if receipt_dir.is_some() {
                        return Err(self.fail("duplicate taskDirectory setting"));
                    }
                    let path = PathBuf::from(map.next_value::<String>()?);
                    if !path.is_absolute() {
                        return Err(self.fail("taskDirectory requires an absolute path"));
                    }
                    receipt_dir = Some(path);
                }
                "taskScope" => {
                    if task_scope.is_some() {
                        return Err(self.fail("duplicate taskScope setting"));
                    }
                    let text = map.next_value::<String>()?;
                    if text.is_empty() {
                        return Err(self.fail("invalid MCP task scope"));
                    }
                    task_scope = Some(text);
                }
                "deferred" => {
                    if deferred.is_some() {
                        return Err(self.fail("duplicate deferred setting"));
                    }
                    let value = map.next_value::<bool>().map_err(|_| {
                        *self.err = Some("deferred must be a boolean");
                        serde::de::Error::custom("deferred must be a boolean")
                    })?;
                    deferred = Some(value);
                }
                "servers" => {
                    self.take_server_map(
                        &mut map,
                        &mut file_servers,
                        "duplicate servers object",
                        "servers requires an object",
                    )?;
                }
                "resolvedServers" => {
                    self.take_server_map(
                        &mut map,
                        &mut resolved_servers,
                        "duplicate resolvedServers object",
                        "resolvedServers requires an object",
                    )?;
                }
                "allowed" => {
                    if allowed.is_some() {
                        return Err(self.fail("duplicate allowed list"));
                    }
                    let names: Vec<String> = map.next_value().map_err(|_| {
                        *self.err = Some("expected an allowed server list");
                        serde::de::Error::custom("expected an allowed server list")
                    })?;
                    allowed = Some(names.into_iter().collect());
                }
                _ => {
                    return Err(self.fail("unknown runvil/mcp field"));
                }
            }
        }
        Ok(Config {
            present: true,
            deferred: deferred.unwrap_or(false),
            receipt_dir,
            task_scope,
            file_servers: file_servers.unwrap_or_default(),
            resolved_servers: resolved_servers.unwrap_or_default(),
            allowed,
        })
    }
}

struct UniqueValue<'a> {
    err: &'a mut Option<&'static str>,
}

impl<'de> DeserializeSeed<'de> for UniqueValue<'_> {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for UniqueValue<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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
        Number::from_f64(v).map(Value::Number).ok_or_else(|| {
            *self.err = Some("invalid JSON number");
            E::custom("invalid JSON number")
        })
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

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = seq.next_element_seed(UniqueValue { err: self.err })? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Value, M::Error> {
        let mut object = Map::new();
        while let Some((key, value)) =
            map.next_entry_seed(PhantomData::<String>, UniqueValue { err: self.err })?
        {
            if object.insert(key, value).is_some() {
                *self.err = Some("duplicate key in MCP configuration");
                return Err(serde::de::Error::custom(
                    "duplicate key in MCP configuration",
                ));
            }
        }
        Ok(Value::Object(object))
    }
}
