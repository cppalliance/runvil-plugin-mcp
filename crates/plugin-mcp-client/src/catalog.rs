//! Run-local MCP catalog snapshots, frozen routes, and pre-dispatch validation.

mod restore;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

use rmcp::model::JsonObject;
use runvil_plugin_sdk::{
    BoxFuture, LuaError, LuaPrelude, LuaValue, Pack, PermissionRequest, Preparation, Refusal,
    RenderContext, ToolCall, ToolError, ToolErrorKind, ToolInfo, ToolOutput, sys,
};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::cache::{ConnKey, Pool};
use crate::plugin::{Config, RunState};
use crate::profile::{self, Profile};
use crate::server::{Dispatch, Format, Ready, Server, Servers, State};
use crate::{prelude, script};

#[cfg(test)]
pub(crate) use restore::{PROFILES, TARGETS};

pub(crate) const MAX_SERVERS: usize = 128;
const MAX_TOOLS: usize = 1000;
const MAX_CATALOG_BYTES: usize = 2 * 1024 * 1024;
const MAX_RUN_TOOLS: usize = 4096;
const MAX_RUN_BYTES: usize = 8 * 1024 * 1024;

pub(crate) fn valid_namespace(name: &str) -> bool {
    !name.is_empty() && name.len() <= 256 && !name.chars().any(char::is_control)
}

pub(crate) fn local_name(server: &str, name: &str) -> String {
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
    let mut encoded = String::with_capacity(hash.len() * 2);
    for byte in hash {
        let _ = write!(encoded, "{byte:02x}");
    }
    format!("x_{}", &encoded[..56])
}

/// Apply the same limits to an original server listing and a restored one.
#[derive(Default)]
pub(crate) struct ListingBudget {
    pub(crate) count: usize,
    bytes: usize,
}

impl ListingBudget {
    pub(crate) fn accept(&mut self, info: &ToolInfo) -> Result<(), &'static str> {
        if self.count >= MAX_TOOLS
            || info.name.is_empty()
            || info.name.chars().any(char::is_control)
            || info.description.is_empty()
            || info.description.len() > sys::RV_MAX_TOOL_TEXT
            || !info.input_schema.is_object()
            || info.input_schema.get("type").is_some_and(|t| t != "object")
            || info.output_schema.as_ref().is_some_and(|s| !s.is_object())
        {
            return Err("invalid or oversized MCP catalog");
        }
        let bytes = serde_json::to_vec(info)
            .map_err(|_| "invalid MCP tool")?
            .len();
        if bytes > sys::RV_MAX_TOOL_JSON - 128 || self.bytes + bytes > MAX_CATALOG_BYTES {
            return Err("invalid or oversized MCP catalog");
        }
        self.bytes += bytes;
        self.count += 1;
        Ok(())
    }
}

/// Active-operation guard that keeps an idle connection alive until a call finishes.
pub(crate) struct OpGuard {
    pool: Arc<Pool>,
    key: ConnKey,
    generation: u64,
}

impl Drop for OpGuard {
    fn drop(&mut self) {
        self.pool.end_op(&self.key, self.generation);
    }
}

#[derive(Clone)]
pub(crate) struct Access {
    pub(crate) run: Arc<RunState>,
    pub(crate) pool: Arc<Pool>,
    pub(crate) servers: Arc<Servers>,
    pub(crate) task_scope: Option<String>,
    pub(crate) allowed: BTreeSet<String>,
    pub(crate) inherit_offline: bool,
}

#[derive(Clone)]
pub(crate) struct Route {
    pub(crate) namespace: String,
    pub(crate) name: String,
    pub(crate) identity: String,
    pub(crate) conn_key: Option<ConnKey>,
    pub(crate) conn_gen: u64,
    pub(crate) host_epoch: u64,
    pub(crate) run_epoch: u64,
    pub(crate) tool: ToolInfo,
}

pub(crate) type Routes = BTreeMap<String, Route>;

#[derive(Default)]
pub(crate) struct RunCatalog {
    pub(crate) routes: Routes,
    pub(crate) profiles: BTreeMap<String, Profile>,
    pub(crate) targets: BTreeMap<String, String>,
    pub(crate) helpers: Vec<ToolInfo>,
    pub(crate) task_recovery: bool,
    pub(crate) conn_keys: BTreeMap<String, (ConnKey, u64, u64, u64)>,
    bytes: usize,
}

impl RunCatalog {
    pub(crate) fn lookup(&self, server: &str, name: &str) -> Option<&Route> {
        self.routes
            .get(&local_name(server, name))
            .filter(|r| r.namespace == server && r.name == name)
    }

    pub(crate) fn has_helper(&self, name: &str) -> bool {
        self.helpers.iter().any(|helper| helper.name == name)
    }

    pub(crate) fn insert(
        &mut self,
        namespace: &str,
        identity: &str,
        conn: Option<(ConnKey, u64, u64, u64)>,
        mut tool: ToolInfo,
    ) -> Result<(), Refusal> {
        let local = local_name(namespace, &tool.name);
        let name = std::mem::replace(&mut tool.name, local.clone());
        tool.pack = None;
        self.bytes += serde_json::to_vec(&tool).map_err(|_| invalid())?.len();
        if self.bytes > MAX_RUN_BYTES || self.routes.len() >= MAX_RUN_TOOLS {
            return Err(Refusal::new("MCP catalog exceeds 8 MiB or 4096 tools"));
        }
        let (conn_key, conn_gen, host_epoch, run_epoch) = match conn {
            Some((k, g, he, re)) => (Some(k), g, he, re),
            None => (None, 0, 0, 0),
        };
        let route = Route {
            namespace: namespace.to_owned(),
            name,
            identity: identity.to_owned(),
            conn_key,
            conn_gen,
            host_epoch,
            run_epoch,
            tool,
        };
        if self.routes.insert(local, route).is_some() {
            return Err(invalid());
        }
        Ok(())
    }
}

pub(crate) fn invalid() -> Refusal {
    Refusal::new("invalid or unauthorized MCP catalog")
}

pub(crate) fn unavailable() -> ToolError {
    ToolError::new(
        ToolErrorKind::Transport,
        "MCP server or tool changed. Start a new run.",
    )
}

/// Frozen route binding checked before dispatch.
#[derive(Clone, Copy)]
pub(crate) struct DispatchTarget<'a> {
    pub(crate) namespace: &'a str,
    pub(crate) identity: &'a str,
    pub(crate) conn_key: &'a ConnKey,
    pub(crate) expected_gen: u64,
    pub(crate) expected_epochs: (u64, u64),
}

pub(crate) enum ToolOperation<'a> {
    Call(&'a JsonObject),
    SubmitTask(&'a JsonObject),
    ResumeTask,
}

impl Access {
    pub(crate) fn task_binding(&self, route: &Route) -> Result<[u8; 32], ToolError> {
        let key = route.conn_key.as_ref().ok_or_else(unavailable)?;
        let credentials = self.servers.task_binding(key).ok_or_else(unavailable)?;
        let owner = (
            &self.task_scope,
            &route.namespace,
            &route.name,
            &route.tool.input_schema,
        );
        let mut binding = Sha256::new();
        binding.update(credentials);
        binding.update(serde_json::to_vec(&owner).map_err(|_| unavailable())?);
        Ok(binding.finalize().into())
    }

    pub(crate) async fn snapshot(
        &self,
        required: bool,
        resources: &str,
    ) -> Result<RunCatalog, Refusal> {
        let config = Config::parse(resources)?;
        let parsed = config.resolve_entries()?;
        let allowed = config.effective_allowed()?;

        // Apply interest delta strictly from the authoritative configured set,
        // never from `allowed`.
        let seq = self.run.seq.fetch_add(1, Ordering::AcqRel) + 1;
        let mut desired = BTreeMap::new();
        let mut valid_servers: BTreeMap<String, (ConnKey, Arc<Server>)> = BTreeMap::new();
        let mut failed_parse: BTreeMap<String, &'static str> = BTreeMap::new();
        let mut to_ensure = Vec::new();
        for (ns, res) in parsed {
            match res {
                Ok((key, dest, policy)) => {
                    desired.insert(ns.clone(), key.clone());
                    to_ensure.push((ns, key, dest, policy));
                }
                Err(msg) => {
                    failed_parse.insert(ns, msg);
                }
            }
        }
        if !to_ensure.is_empty() {
            let handle = (self.run.host.runtime_init)()?;
            self.servers.set_runtime(handle);
        }
        let outcome = self.pool.update_owner(self.run.owner_id, seq, desired);
        if outcome.stale {
            return Err(Refusal::new("superseded MCP selection"));
        }
        for (ns, key, dest, policy) in to_ensure {
            let start = allowed.contains(&ns) || !config.deferred;
            let server = self.servers.ensure_server(key.clone(), dest, policy, start);
            valid_servers.insert(ns, (key, server));
        }

        let selected: Vec<_> = allowed
            .iter()
            .filter_map(|ns| valid_servers.get(ns).map(|(_, s)| Arc::clone(s)))
            .collect();
        futures_util::future::join_all(selected.iter().map(|s| s.prepare(required))).await;
        if required {
            let invalidated = selected.iter().filter(
                |s| matches!(&*s.state.borrow(), State::Ready(ready) if ready.invalidated()),
            );
            futures_util::future::join_all(invalidated.map(|s| s.prepare(true))).await;
        }
        let mut catalog = RunCatalog {
            task_recovery: self.servers.receipt_dir().is_some(),
            ..RunCatalog::default()
        };
        let mut failed = Vec::new();
        for namespace in &allowed {
            if let Some(msg) = failed_parse.get(namespace) {
                failed.push(format!("{namespace}: {msg}"));
                continue;
            }
            let Some((conn_key, server)) = valid_servers.get(namespace) else {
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
            let (host_epoch, run_epoch) = self.pool.epochs(self.run.owner_id, namespace);
            let conn_tuple = (conn_key.clone(), server.generation, host_epoch, run_epoch);
            catalog
                .conn_keys
                .insert(namespace.clone(), conn_tuple.clone());
            catalog
                .profiles
                .insert(namespace.clone(), Profile::new(&info, ready.catalog.len()));
            catalog
                .targets
                .insert(namespace.clone(), server.identity.clone());
            for original in ready.catalog.values() {
                catalog.insert(
                    namespace,
                    &server.identity,
                    Some(conn_tuple.clone()),
                    (**original).clone(),
                )?;
            }
        }
        if required && !failed.is_empty() && failed.len() == allowed.len() {
            return Err(Refusal::new(failed.join(", ")));
        }
        catalog.add_helpers(None)?;
        Ok(catalog)
    }

    pub(crate) async fn tool_dispatch(
        &self,
        route: &Route,
        call: ToolCall<'_>,
        operation: ToolOperation<'_>,
    ) -> Result<Dispatch, ToolError> {
        let target = DispatchTarget {
            namespace: &route.namespace,
            identity: &route.identity,
            conn_key: route.conn_key.as_ref().ok_or_else(unavailable)?,
            expected_gen: route.conn_gen,
            expected_epochs: (route.host_epoch, route.run_epoch),
        };
        let matches = |ready: &Ready| {
            (matches!(operation, ToolOperation::Call(_))
                || ready
                    .peer
                    .peer_info()
                    .is_some_and(|info| profile::supports_tasks(&info)))
                && ready
                    .catalog
                    .get(&route.name)
                    .is_some_and(|info| info.input_schema == route.tool.input_schema)
        };
        if let ToolOperation::Call(arguments) | ToolOperation::SubmitTask(arguments) = operation {
            // Do not hold a queue slot or a watch borrow during human review.
            let server = self.authorize(target, call.resources())?;
            match &*server.state.borrow() {
                State::Failed(_) => return Err(unavailable()),
                State::Ready(ready) if !matches(ready) => {
                    self.pool.mark_catalog_gap(target.conn_key, false);
                    return Err(unavailable());
                }
                _ => {}
            }
            call.request_permission(|| {
                PermissionRequest::new("mcp.call", &route.namespace)
                    .detail("Tool", &route.name)
                    .detail("Arguments", Value::Object(arguments.clone()).to_string())
            })
            .await?;
        }
        self.dispatch(target, call.resources(), matches).await
    }

    fn authorize(
        &self,
        target: DispatchTarget<'_>,
        call_resources: &str,
    ) -> Result<Arc<Server>, ToolError> {
        let DispatchTarget {
            namespace,
            identity,
            conn_key,
            expected_gen,
            expected_epochs,
        } = target;
        let config = Config::parse(call_resources).map_err(|_| unavailable())?;
        let allowed = config.effective_allowed().map_err(|_| unavailable())?;
        if !allowed.contains(namespace) {
            return Err(unavailable());
        }
        let entries = config.resolve_entries().map_err(|_| unavailable())?;
        let Some(Ok((current_key, _, _))) = entries.get(namespace) else {
            return Err(unavailable());
        };
        if current_key != conn_key {
            return Err(unavailable());
        }
        let (host_epoch, run_epoch) = self.pool.epochs(self.run.owner_id, namespace);
        if (host_epoch, run_epoch) != expected_epochs {
            return Err(unavailable());
        }
        let server = self.servers.get(conn_key).ok_or_else(unavailable)?;
        if server.identity != identity || server.generation != expected_gen {
            return Err(unavailable());
        }
        Ok(server)
    }

    pub(crate) async fn dispatch(
        &self,
        target: DispatchTarget<'_>,
        call_resources: &str,
        check: impl FnOnce(&Ready) -> bool,
    ) -> Result<Dispatch, ToolError> {
        let server = self.authorize(target, call_resources)?;
        let conn_key = target.conn_key;
        let op_gen = self.pool.begin_op(conn_key).ok_or_else(unavailable)?;
        let op_guard = OpGuard {
            pool: Arc::clone(&self.pool),
            key: conn_key.clone(),
            generation: op_gen,
        };
        if op_gen != target.expected_gen {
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
        if self.pool.epochs(self.run.owner_id, target.namespace) != target.expected_epochs
            || self.pool.live_generation(conn_key) != Some(target.expected_gen)
        {
            return Err(unavailable());
        }
        if !check(ready) {
            // Mark the listing invalid so the next explicit selection refreshes.
            self.pool.mark_catalog_gap(conn_key, false);
            return Err(unavailable());
        }
        Ok(Dispatch {
            runtime: self.servers.runtime_handle().ok_or_else(unavailable)?,
            peer: ready.peer.clone(),
            permit,
            _op_guard: op_guard,
        })
    }
}

pub(crate) struct Catalog {
    access: Access,
    snapshot: Arc<OnceLock<RunCatalog>>,
}

impl Catalog {
    pub(crate) fn new(access: Access) -> Self {
        Self {
            access,
            snapshot: Arc::default(),
        }
    }
}

impl Pack for Catalog {
    fn prepare(
        &self,
        mode: Preparation,
        resources: &str,
    ) -> Option<BoxFuture<'static, Result<Value, Refusal>>> {
        let access = self.access.clone();
        let target = Arc::clone(&self.snapshot);
        let owned_resources = resources.to_owned();
        Some(Box::pin(async move {
            let snapshot = match mode {
                Preparation::Restore { tools, metadata } => access.restore(tools, &metadata)?,
                other => {
                    access
                        .snapshot(matches!(other, Preparation::Required), &owned_resources)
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
        cx: &RenderContext<'_>,
        mut offered: Vec<ToolInfo>,
    ) -> Result<Vec<ToolInfo>, Refusal> {
        let snapshot = self.snapshot.get().ok_or_else(invalid)?;
        let config = Config::parse(cx.resources())?;
        let allowed = if config.present {
            Some(config.effective_allowed()?)
        } else {
            None
        };
        offered.retain(|tool| {
            let Some(route) = snapshot.routes.get(&tool.name) else {
                return false;
            };
            allowed
                .as_ref()
                .is_none_or(|list| list.contains(&route.namespace))
        });
        Ok(offered)
    }

    fn open<'a>(&self, lua: &LuaPrelude<'a>, env: LuaValue<'a>, id: &str) -> Result<(), LuaError> {
        prelude::install(lua, env, id, Arc::clone(&self.snapshot))
    }

    fn call<'a>(&'a self, call: ToolCall<'a>) -> BoxFuture<'a, Result<ToolOutput, ToolError>> {
        Box::pin(async move {
            let snapshot = self.snapshot.get().ok_or_else(unavailable)?;
            if script::is_helper(call.tool()) {
                return script::call(&self.access, snapshot, call)
                    .await
                    .map(ToolOutput::untrusted);
            }
            let route = snapshot.routes.get(call.tool()).ok_or_else(unavailable)?;
            let args = serde_json::from_str(call.arguments()).map_err(|_| {
                ToolError::new(
                    ToolErrorKind::InvalidArguments,
                    "expected a JSON argument object",
                )
            })?;
            let dispatch = self
                .access
                .tool_dispatch(route, call, ToolOperation::Call(&args))
                .await?;
            dispatch
                .call(route.name.clone(), args, Format::Text)
                .await
                .map(ToolOutput::untrusted)
        })
    }
}
