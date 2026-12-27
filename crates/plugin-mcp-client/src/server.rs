//! One configured server: its connection task, state watch, and catalog refresh loop.

mod dispatch;
mod http;
mod listing;
mod session;
pub(crate) mod task;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rmcp::model::ProtocolVersion;
use rmcp::service::{ClientLifecycleMode, ClientServiceExt, Peer, RoleClient};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use runvil_plugin_sdk::ToolInfo;
use tokio::runtime::Handle;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;

use crate::entry::Destination;
use crate::policy::Policy;
use dispatch::handshake_cause;
pub(crate) use dispatch::{Dispatch, Format, make_service_error};
use http::{HttpClient, StartupGate, StartupGuard, build_client};
use listing::list_ready;
use session::Session;

/// Maximum `tools/list` pages accepted from one MCP server.
pub(crate) const MAX_LIST_PAGES: usize = 64;

/// Shared connection table owned by one loaded [`crate::Mcp`] instance.
#[derive(Default)]
pub(crate) struct Servers {
    pub(crate) connections: BTreeMap<String, Server>,
    pub(crate) runtime: Option<Handle>,
    pub(crate) deferred: bool,
    pub(crate) receipt_dir: Option<std::path::PathBuf>,
    pub(crate) task_bindings: BTreeMap<String, [u8; 32]>,
}

impl Servers {
    pub(crate) fn abort_all(&self) {
        for server in self.connections.values() {
            if let Some(connection) = &server.connection {
                connection.abort();
            }
        }
    }
}

/// The current connection. A legacy session can return to `Starting` while
/// a replacement negotiates and lists its tools.
#[derive(Debug)]
pub(crate) enum State {
    Starting,
    Ready(Ready),
    Failed(String),
}

impl State {
    pub(crate) fn pending(&self) -> bool {
        match self {
            Self::Starting => true,
            Self::Ready(ready) => ready.session.is_expired(),
            Self::Failed(_) => false,
        }
    }
}

/// A connected peer and its last complete tool listing.
#[derive(Debug)]
pub(crate) struct Ready {
    session: Arc<Session>,
    refresh: Arc<Notify>,
    generation: usize,
    expires: Option<Instant>,
    single_use: bool,
    used: AtomicBool,
    pub(crate) peer: Peer<RoleClient>,
    /// Shared [`ToolInfo`] definitions for every listed MCP tool, keyed by tool name.
    pub(crate) catalog: BTreeMap<String, Arc<ToolInfo>>,
}

impl Ready {
    fn new(
        catalog: BTreeMap<String, Arc<ToolInfo>>,
        peer: Peer<RoleClient>,
        session: Arc<Session>,
        generation: usize,
        expires: Option<Instant>,
        single_use: bool,
    ) -> Self {
        Self {
            session,
            refresh: Arc::default(),
            generation,
            expires,
            single_use,
            used: AtomicBool::new(false),
            peer,
            catalog,
        }
    }

    pub(crate) fn mark_used(&self) {
        self.used.store(true, Ordering::Release);
    }

    pub(crate) fn invalidated(&self) -> bool {
        self.generation != self.session.generation()
    }

    fn stale(&self) -> bool {
        self.invalidated()
            || self.expires.is_some_and(|expiry| Instant::now() >= expiry)
            || (self.single_use && self.used.load(Ordering::Acquire))
    }
}

/// A server's connection: a watch on the connection task's state, and the
/// task (or `None` when the entry was refused at parse time).
#[derive(Debug)]
pub(crate) struct Server {
    /// One permit starts a deferred connection. Further notifications have no effect.
    pub(crate) start: Arc<Notify>,
    pub(crate) state: watch::Receiver<State>,
    pub(crate) identity: String,
    pub(crate) policy: Policy,
    pub(crate) connection: Option<JoinHandle<()>>,
}

impl Server {
    /// Ask the connection task for a new generation. Every waiter on the
    /// same stale listing shares one notification and one replacement.
    pub(crate) async fn prepare(&self, required: bool) {
        let mut rx = self.state.clone();
        if required && rx.wait_for(|state| !state.pending()).await.is_err() {
            return;
        }
        let refreshing = match &*rx.borrow_and_update() {
            State::Ready(ready) if ready.stale() => {
                ready.refresh.notify_one();
                true
            }
            _ => false,
        };
        if required && refreshing && rx.changed().await.is_ok() {
            let _ = rx.wait_for(|state| !state.pending()).await;
        }
    }
}

impl Drop for Server {
    /// Aborts the connection task, which drops the running service and so
    /// ends the HTTP session.
    fn drop(&mut self) {
        if let Some(connection) = &self.connection {
            connection.abort();
        }
    }
}

/// The wait before the next attempt after `failures` failed ones: one
/// second, doubling, at most a minute.
fn retry_delay(failures: u32) -> Duration {
    Duration::from_secs(1 << failures.min(6)).min(Duration::from_mins(1))
}

fn seconds(duration: Duration) -> String {
    let n = duration.as_secs();
    format!("{n} second{}", if n == 1 { "" } else { "s" })
}

/// Publish only complete listings. A failed refresh makes this server
/// unavailable for new calls without cancelling work already in flight.
async fn maintain_catalog(
    server: &str,
    mut ready: Ready,
    state: &watch::Sender<State>,
    deadline: Duration,
) {
    let peer = ready.peer.clone();
    let session = ready.session.clone();
    loop {
        let refresh = ready.refresh.clone();
        state.send_replace(State::Ready(ready));
        refresh.notified().await;
        let mut failures = 0;
        ready = loop {
            let listing = list_ready(server, &peer, session.clone());
            let reason = match tokio::time::timeout(deadline, listing).await {
                Ok(Ok(next)) => break next,
                Ok(Err(error)) => error,
                Err(_) => "MCP tool list refresh timed out".to_owned(),
            };
            state.send_replace(State::Failed(reason));
            tokio::time::sleep(retry_delay(failures)).await;
            failures = failures.saturating_add(1);
        };
    }
}

/// Connects to `entry`, the server named `server` in the configuration,
/// and publishes `Ready` or `Failed` on `state`, giving each attempt
/// `deadline`. After a handshake or listing failure it publishes the reason, waits [`retry_delay`],
/// and tries again until an attempt succeeds. Then it keeps the
/// connection open until the task is aborted or the transport ends.
/// A closed transport publishes failure before the next reconnect attempt.
pub(crate) async fn run(
    server: String,
    entry: Destination,
    deadline: Duration,
    state: watch::Sender<State>,
) {
    // Construct the pool only for HTTP and keep it scoped to one destination.
    let mut http = None;
    let mut failures = 0;
    loop {
        let (gate_tx, gate_rx) = watch::channel(StartupGate::Active);
        let guard = StartupGuard::new(gate_tx);
        let session = Arc::new(Session::default());
        // The headers go through the config, never a caller-built client, and
        // never `auth_header`, which adds `Bearer` itself and would double the
        // one an `Authorization` value already holds.
        let start = async {
            let config = session.clone();
            let lifecycle = ClientLifecycleMode::Auto {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
                legacy_version: None,
            };
            let service = match &entry {
                Destination::Remote(remote) => {
                    let client = match &http {
                        Some(client) => client,
                        None => http.insert(build_client()?),
                    };
                    let mut transport =
                        StreamableHttpClientTransportConfig::with_uri(remote.url.clone())
                            // Session recovery would repeat the original tools/call.
                            .reinit_on_expired_session(false)
                            .custom_headers(remote.headers.clone());
                    transport.retry_config = session.clone();
                    config
                        .serve_with_lifecycle(
                            StreamableHttpClientTransport::with_client(
                                HttpClient {
                                    inner: client.clone(),
                                    startup: gate_rx,
                                    session: session.clone(),
                                },
                                transport,
                            ),
                            lifecycle,
                        )
                        .await
                }
                Destination::Local(local) => {
                    config
                        .serve_with_lifecycle(local.launch()?, lifecycle)
                        .await
                }
            }
            .map_err(|e| format!("the MCP handshake failed: {}", handshake_cause(&e)))?;
            guard.disarm();
            // A failed refresh must not silently republish expired definitions.
            let cache = service
                .response_cache_config()
                .await
                .with_serve_stale_on_error(false);
            service.set_response_cache_config(cache).await;
            let ready = list_ready(&server, service.peer(), session.clone()).await?;
            Ok::<_, String>((service, ready))
        };
        let reason = match tokio::time::timeout(deadline, start).await {
            Ok(Ok((service, ready))) => {
                failures = 0;
                let peer = ready.peer.clone();
                let catalogs = async {
                    tokio::join!(
                        maintain_catalog(&server, ready, &state, deadline),
                        session.listen(&peer, deadline)
                    );
                };
                tokio::select! {
                    _ = catalogs => unreachable!(),
                    _ = service.waiting() => "MCP connection closed".to_owned(),
                    _ = session.reconnect.notified() => {
                        state.send_replace(State::Starting);
                        tokio::time::sleep(retry_delay(0)).await;
                        continue;
                    }
                }
            }
            Ok(Err(reason)) => reason,
            Err(_) => format!(
                "the MCP server did not finish starting within {}",
                seconds(deadline)
            ),
        };

        state.send_replace(State::Failed(reason));
        tokio::time::sleep(retry_delay(failures)).await;
        failures = failures.saturating_add(1);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::io::{BufReader, DuplexStream};

    use super::session::tests::{connection, request, write};
    use super::*;
    use crate::policy::DEFAULT_STARTUP as STARTUP_DEADLINE;

    #[tokio::test]
    async fn tool_changes_invalidate_cached_listings_in_both_protocol_eras() {
        for modern in [false, true] {
            tokio::time::timeout(Duration::from_secs(5), check_change(modern))
                .await
                .unwrap();
        }
    }

    async fn check_change(modern: bool) {
        let (session, service, mut io) = connection(modern).await;
        let answer = async |io: &mut BufReader<DuplexStream>, name: &str| {
            let req = request(io, "tools/list").await;
            write(
                io,
                json!({"jsonrpc":"2.0","id":req["id"],"result":{
                    "resultType":"complete","ttlMs":60000,"cacheScope":"public",
                    "tools":[{"name":name,"inputSchema":{"type":"object"}}]
                }}),
            )
            .await;
        };
        let list = || list_ready("demo", service.peer(), session.clone());
        let (old, ()) = tokio::join!(list(), answer(&mut io, "old"));
        let mut old = old.unwrap();
        let expiry = old.expires.replace(Instant::now());
        assert!(
            old.stale(),
            "a positive lifetime can expire before first use"
        );
        old.expires = expiry;
        old.mark_used();
        assert!(!old.stale());
        let check = async {
            let mut params = json!({});
            if modern {
                let req = request(&mut io, "subscriptions/listen").await;
                assert_eq!(
                    req["params"]["notifications"],
                    json!({"toolsListChanged":true})
                );
                params["_meta"] = json!({"io.modelcontextprotocol/subscriptionId":req["id"]});
                write(&mut io, json!({"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged",
                    "params":{"_meta":params["_meta"],"notifications":req["params"]["notifications"]}})).await;
                while !old.invalidated() {
                    tokio::task::yield_now().await;
                }
            }
            let before = session.generation();
            write(&mut io, json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":params})).await;
            while session.generation() == before {
                tokio::task::yield_now().await;
            }
            let interrupted = async {
                let first = request(&mut io, "tools/list").await;
                write(
                    &mut io,
                    json!({"jsonrpc":"2.0","id":first["id"],"result":{
                        "resultType":"complete","ttlMs":60000,"cacheScope":"public",
                        "tools":[{"name":"obsolete","inputSchema":{"type":"object"}}],
                        "nextCursor":"old-page"
                    }}),
                )
                .await;
                let second = request(&mut io, "tools/list").await;
                assert_eq!(second["params"]["cursor"], "old-page");
                let before = session.generation();
                write(&mut io, json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":params})).await;
                while session.generation() == before {
                    tokio::task::yield_now().await;
                }
                write(
                    &mut io,
                    json!({"jsonrpc":"2.0","id":second["id"],"result":{
                        "resultType":"complete","ttlMs":60000,"cacheScope":"public","tools":[]
                    }}),
                )
                .await;
                answer(&mut io, "new").await;
            };
            let (new, ()) = tokio::join!(list(), interrupted);
            let new = new.unwrap();
            assert_eq!(new.catalog.len(), 1);
            assert!(new.catalog.contains_key("new"));
            assert!(!new.invalidated());
            assert!(old.catalog.contains_key("old"));
        };
        tokio::select! {
            () = session.listen(service.peer(), STARTUP_DEADLINE), if modern => panic!("subscription ended"),
            () = check => {}
        }
    }
}
