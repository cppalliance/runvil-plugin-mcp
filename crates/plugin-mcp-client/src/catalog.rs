//! Frozen per-run MCP catalogs, Host permissions, tool routing, and Pack execution.

mod restore;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::{Arc, OnceLock};

use runvil_plugin_sdk::{
    BoxFuture, Caller, LuaError, LuaPrelude, LuaValue, Pack, PluginHost, PluginRun, Preparation,
    Refusal, RenderContext, ToolCall, ToolError, ToolErrorKind, ToolInfo, ToolOutput, sys,
};
use serde_json::Value;
use sha2::{Digest, Sha256};

#[cfg(test)]
pub(crate) use restore::{PROFILES, TARGETS};

use crate::prelude;
use crate::profile::{self, Profile};
use crate::script;
use crate::server::{Dispatch, Format, Ready, Servers, State};
use crate::structured;

pub(crate) const MAX_SERVERS: usize = 128;
pub(crate) const MAX_TOOLS: usize = 1_000;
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

#[derive(Clone)]
pub(crate) struct Access {
    pub(crate) servers: Arc<Servers>,
    pub(crate) allowed: BTreeSet<String>,
    pub(crate) inherit_offline: bool,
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

pub(crate) struct Route {
    pub(crate) namespace: String,
    pub(crate) name: String,
    pub(crate) identity: String,
    pub(crate) tool: ToolInfo,
}

pub(crate) type Routes = BTreeMap<String, Route>;

#[derive(Default)]
pub(crate) struct RunCatalog {
    pub(crate) routes: Routes,
    pub(crate) profiles: BTreeMap<String, Profile>,
    pub(crate) targets: BTreeMap<String, String>,
    pub(crate) helpers: Vec<ToolInfo>,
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

pub(crate) fn invalid() -> Refusal {
    Refusal::new("invalid or unauthorized MCP catalog")
}

pub(crate) fn unavailable() -> ToolError {
    ToolError::new(
        ToolErrorKind::Transport,
        "MCP server or tool changed. Start a new run.",
    )
}

impl Access {
    pub(crate) fn start_selected(&self) {
        for server in self
            .allowed
            .iter()
            .filter_map(|k| self.servers.connections.get(k))
        {
            server.start.notify_one();
        }
    }

    pub(crate) async fn snapshot(&self, required: bool) -> Result<RunCatalog, Refusal> {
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

    pub(crate) async fn dispatch(
        &self,
        namespace: &str,
        identity: &str,
        check: impl FnOnce(&Ready) -> bool,
    ) -> Result<Dispatch, ToolError> {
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
        Ok(Dispatch {
            runtime: self.servers.runtime.clone().ok_or_else(unavailable)?,
            peer: ready.peer.clone(),
            permit,
        })
    }
}

struct Catalog {
    access: Access,
    snapshot: Arc<OnceLock<RunCatalog>>,
}

impl Pack for Catalog {
    fn prepare(&self, mode: Preparation) -> Option<BoxFuture<'static, Result<Value, Refusal>>> {
        let access = self.access.clone();
        let target = Arc::clone(&self.snapshot);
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
        prelude::install(lua, env, id, Arc::clone(&self.snapshot))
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
                    Format::Task
                } else {
                    Format::Structured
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
                (route, args, Format::Text)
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
