//! Application-scoped MCP Plugin lifetime, credential parsing, and Host attachment.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread::JoinHandle;

use runvil_plugin_sdk::{PackInfo, Plugin, PluginHost, Refusal};
use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::{Deserializer, Map, Number, Value};
use tokio::runtime::Builder;
use tokio::sync::{Notify, oneshot, watch};

use crate::catalog::{self, Access};
use crate::entry;
use crate::policy::Policy;
use crate::server::{self, Server, Servers, State};

/// Loaded MCP Plugin for one application.
///
/// Without configuration, live preparation produces an empty catalog.
/// Credential-free restoration can still expose recorded tools permitted by
/// the Host.
pub struct Mcp {
    pub(crate) servers: Arc<Servers>,
    thread: Option<(oneshot::Sender<()>, JoinHandle<()>)>,
}

impl Mcp {
    #[cfg(test)]
    pub(crate) fn has_thread(&self) -> bool {
        self.thread.is_some()
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        // Stop every connection task and join the runtime thread before unload
        // because a dynamic library may be unmapped right after drop returns.
        if let Some((stop, thread)) = self.thread.take() {
            self.servers.abort_all();
            let _ = stop.send(());
            let _ = thread.join();
        }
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

    fn load() -> Result<Self, Refusal> {
        Self::load_with("{}")
    }

    fn load_with(credentials: &str) -> Result<Self, Refusal> {
        let Credentials {
            deferred,
            receipt_dir,
            file_servers: entries,
            resolved_servers: resolved_entries,
        } = Credentials::parse(credentials)?;
        if entries.len().saturating_add(resolved_entries.len()) > catalog::MAX_SERVERS {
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
                if !catalog::valid_namespace(&name) {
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
        let (stop, wait) = oneshot::channel();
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
        let mut task_bindings = BTreeMap::new();
        for (name, result) in parsed {
            let (tx, state) = watch::channel(State::Starting);
            let start = Arc::new(Notify::new());
            let (identity, policy, connection) = match result {
                Ok((identity, dest, policy)) => {
                    if receipt_dir.is_some() {
                        task_bindings.insert(name.clone(), dest.task_binding());
                    }
                    let gate = Arc::clone(&start);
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
                receipt_dir,
                task_bindings,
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
            servers: Arc::clone(&self.servers),
            allowed,
            task_scope: settings
                .get("taskScope")
                .map(|value| {
                    value
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .ok_or_else(|| Refusal::new("invalid MCP task scope"))
                })
                .transpose()?,
            inherit_offline: settings.get("servers").is_none()
                && self.servers.connections.is_empty(),
        })))
    }
}

struct Credentials {
    deferred: bool,
    receipt_dir: Option<PathBuf>,
    file_servers: Map<String, Value>,
    resolved_servers: Map<String, Value>,
}

impl Credentials {
    fn parse(raw: &str) -> Result<Self, Refusal> {
        let mut reason = None;
        let mut deserializer = Deserializer::from_str(raw);
        let parsed = CredentialsSeed { err: &mut reason }.deserialize(&mut deserializer);
        if parsed.is_ok()
            && deserializer.end().is_ok()
            && let Ok(credentials) = parsed
        {
            return Ok(credentials);
        }
        Err(Refusal::new(
            reason.unwrap_or("invalid application configuration"),
        ))
    }
}

struct CredentialsSeed<'a> {
    err: &'a mut Option<&'static str>,
}

impl<'de> DeserializeSeed<'de> for CredentialsSeed<'_> {
    type Value = Credentials;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_map(CredentialsVisitor { err: self.err })
    }
}

struct CredentialsVisitor<'a> {
    err: &'a mut Option<&'static str>,
}

impl CredentialsVisitor<'_> {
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

impl<'de> Visitor<'de> for CredentialsVisitor<'_> {
    type Value = Credentials;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("application configuration object")
    }

    fn visit_map<M: MapAccess<'de>>(mut self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut deferred = None;
        let mut receipt_dir = None;
        let mut file_servers = None;
        let mut resolved_servers = None;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "mcpTaskDirectory" => {
                    if receipt_dir.is_some() {
                        return Err(self.fail("duplicate mcpTaskDirectory setting"));
                    }
                    let path = PathBuf::from(map.next_value::<String>()?);
                    if !path.is_absolute() {
                        return Err(self.fail("mcpTaskDirectory requires an absolute path"));
                    }
                    receipt_dir = Some(path);
                }
                "mcpDeferred" => {
                    if deferred.is_some() {
                        return Err(self.fail("duplicate mcpDeferred setting"));
                    }
                    let value = map.next_value::<bool>().map_err(|_| {
                        *self.err = Some("mcpDeferred must be a boolean");
                        serde::de::Error::custom("mcpDeferred must be a boolean")
                    })?;
                    deferred = Some(value);
                }
                "mcpServers" => {
                    self.take_server_map(
                        &mut map,
                        &mut file_servers,
                        "duplicate mcpServers object",
                        "mcpServers requires an object",
                    )?;
                }
                "mcpResolvedServers" => {
                    self.take_server_map(
                        &mut map,
                        &mut resolved_servers,
                        "duplicate mcpResolvedServers object",
                        "mcpResolvedServers requires an object",
                    )?;
                }
                _ => {
                    // Ignore unrelated application credentials owned by other Plugins.
                    let _ = map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(Credentials {
            deferred: deferred.unwrap_or(false),
            receipt_dir,
            file_servers: file_servers.unwrap_or_default(),
            resolved_servers: resolved_servers.unwrap_or_default(),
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
