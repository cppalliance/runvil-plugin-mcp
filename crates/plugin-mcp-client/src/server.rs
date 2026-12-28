//! One configured server: its connection task, state watch, and catalog refresh loop.

mod dispatch;
mod http;
mod listing;
mod session;
pub(crate) mod task;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rmcp::model::ProtocolVersion;
use rmcp::service::{ClientLifecycleMode, ClientServiceExt, Peer, RoleClient};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use runvil_plugin_sdk::ToolInfo;
use tokio::runtime::Handle;
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::JoinHandle;

use crate::cache::{Clock, ConnKey, Era, Pool};
use crate::entry::Destination;
use crate::policy::Policy;
use dispatch::handshake_cause;
pub(crate) use dispatch::{Dispatch, Format, make_service_error};
use http::{HttpClient, StartupGate, StartupGuard, build_client};
use listing::list_ready;
use session::Session;

/// Maximum `tools/list` pages accepted from one MCP server.
pub(crate) const MAX_LIST_PAGES: usize = 64;

/// Shared connection and runtime coordinator owned by one loaded [`crate::Mcp`] instance.
pub(crate) struct Servers {
    pub(crate) pool: Arc<Pool>,
    pub(crate) inner: std::sync::Mutex<ServersInner>,
    pub(crate) runtime: std::sync::Mutex<Option<Handle>>,
    pub(crate) receipt_dir: std::sync::Mutex<Option<std::path::PathBuf>>,
}

#[derive(Default)]
pub(crate) struct ServersInner {
    pub(crate) entries: BTreeMap<ConnKey, Arc<Server>>,
    pub(crate) task_bindings: BTreeMap<ConnKey, [u8; 32]>,
}

impl Servers {
    pub(crate) fn new(
        pool: Arc<Pool>,
        runtime: Option<Handle>,
        receipt_dir: Option<std::path::PathBuf>,
    ) -> Self {
        Self {
            pool,
            inner: std::sync::Mutex::new(ServersInner::default()),
            runtime: std::sync::Mutex::new(runtime),
            receipt_dir: std::sync::Mutex::new(receipt_dir),
        }
    }

    pub(crate) fn set_runtime(&self, handle: Handle) {
        *self
            .runtime
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(handle);
    }

    pub(crate) fn runtime_handle(&self) -> Option<Handle> {
        self.runtime
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn receipt_dir(&self) -> Option<std::path::PathBuf> {
        self.receipt_dir
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn get(&self, key: &ConnKey) -> Option<Arc<Server>> {
        let server = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entries
            .get(key)
            .cloned()?;
        (self.pool.live_generation(key) == Some(server.generation)).then_some(server)
    }

    pub(crate) fn task_binding(&self, key: &ConnKey) -> Option<[u8; 32]> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .task_bindings
            .get(key)
            .copied()
    }

    pub(crate) fn ensure_server(
        &self,
        key: ConnKey,
        dest: Destination,
        policy: Policy,
        warm_now: bool,
    ) -> Arc<Server> {
        let binding = self.receipt_dir().is_some().then(|| dest.task_binding());
        let runtime = self.runtime_handle();
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(server) = guard
            .entries
            .get(&key)
            .filter(|s| self.pool.live_generation(&key) == Some(s.generation))
            .cloned()
        {
            drop(guard);
            if warm_now {
                server.start.notify_one();
            }
            return server;
        }
        let identity = dest.identity();
        let (tx, state) = watch::channel(State::Starting);
        let start = Arc::new(Notify::new());
        if warm_now {
            start.notify_one();
        }
        let policy = Arc::new(policy);
        let mut handle_abort = None;
        let mut task_guard = None;
        if let Some(runtime) = runtime {
            let gate = Arc::clone(&start);
            let pool = Arc::clone(&self.pool);
            let ck = key.clone();
            let startup = policy.startup;
            let namespace = key.namespace.clone();
            let jh = runtime.spawn(async move {
                gate.notified().await;
                run(namespace, dest, startup, tx, pool, ck).await;
            });
            handle_abort = Some(jh.abort_handle());
            task_guard = Some(jh);
        }
        let generation = self.pool.register_connection(key.clone(), handle_abort);
        let server = Arc::new(Server {
            generation,
            start,
            state,
            identity,
            policy,
            connection: std::sync::Mutex::new(task_guard),
        });
        guard.entries.insert(key.clone(), Arc::clone(&server));
        if let Some(b) = binding {
            guard.task_bindings.insert(key, b);
        }
        server
    }

    pub(crate) fn abort_all(&self) {
        let aborts = self.pool.abort_all();
        for abort in aborts {
            abort.abort();
        }
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for server in guard.entries.values() {
            if let Some(conn) = server
                .connection
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
            {
                conn.abort();
            }
        }
        guard.entries.clear();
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
pub(crate) struct Ready {
    session: Arc<Session>,
    refresh: Arc<Notify>,
    generation: usize,
    expires: Option<Duration>,
    single_use: bool,
    used: AtomicBool,
    clock: Arc<dyn Clock>,
    pub(crate) peer: Peer<RoleClient>,
    /// Shared [`ToolInfo`] definitions for every listed MCP tool, keyed by tool name.
    pub(crate) catalog: BTreeMap<String, Arc<ToolInfo>>,
}

impl std::fmt::Debug for Ready {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ready")
            .field("generation", &self.generation)
            .field("tools", &self.catalog.len())
            .finish_non_exhaustive()
    }
}

impl Ready {
    fn new(
        catalog: BTreeMap<String, Arc<ToolInfo>>,
        peer: Peer<RoleClient>,
        session: Arc<Session>,
        generation: usize,
        freshness: crate::cache::CatalogFreshness,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            session,
            refresh: Arc::default(),
            generation,
            expires: freshness.expires_at,
            single_use: freshness.single_use,
            used: AtomicBool::new(freshness.used),
            clock,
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
            || self
                .expires
                .is_some_and(|expiry| self.clock.now() >= expiry)
            || (self.single_use && self.used.load(Ordering::Acquire))
    }
}

/// A server's connection: a watch on the connection task's state, and the
/// task (or `None` when the entry was refused at parse time).
#[derive(Debug)]
pub(crate) struct Server {
    pub(crate) generation: u64,
    /// One permit starts a deferred connection. Further notifications have no effect.
    pub(crate) start: Arc<Notify>,
    pub(crate) state: watch::Receiver<State>,
    pub(crate) identity: String,
    pub(crate) policy: Arc<Policy>,
    pub(crate) connection: std::sync::Mutex<Option<JoinHandle<()>>>,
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
        if let Some(connection) = self
            .connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            connection.abort();
        }
    }
}

/// The wait before the next attempt after `failures` failed ones: one
/// second, doubling, at most a minute.
fn retry_delay(failures: u32) -> Duration {
    Duration::from_secs(1 << failures.min(6)).min(Duration::from_secs(60))
}

fn seconds(duration: Duration) -> String {
    let n = duration.as_secs();
    format!("{n} second{}", if n == 1 { "" } else { "s" })
}

/// Publish only complete listings. A failed refresh makes this server
/// unavailable for new calls without cancelling work already in flight.
async fn maintain_catalog(
    server: &str,
    destination_id: &str,
    conn_key: &ConnKey,
    pool: &Pool,
    mut ready: Ready,
    state: &watch::Sender<State>,
    deadline: Duration,
) {
    let peer = ready.peer.clone();
    let session = ready.session.clone();
    let clock = Arc::clone(pool.clock());
    loop {
        let refresh = ready.refresh.clone();
        state.send_replace(State::Ready(ready));
        refresh.notified().await;
        let mut failures = 0;
        ready = loop {
            let listing = list_ready(
                server,
                destination_id,
                conn_key.fingerprint,
                &peer,
                session.clone(),
                Arc::clone(&clock),
            );
            let reason = match tokio::time::timeout(deadline, listing).await {
                Ok(Ok((next, retained))) => {
                    if let Some(cat) = retained {
                        pool.store_catalog(conn_key, cat);
                    }
                    break next;
                }
                Ok(Err(error)) => error,
                Err(_) => "MCP tool list refresh timed out".to_owned(),
            };
            state.send_replace(State::Failed(reason));
            tokio::time::sleep(retry_delay(failures)).await;
            failures = failures.saturating_add(1);
        };
    }
}

struct SubGuard(Option<JoinHandle<()>>);

impl Drop for SubGuard {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

/// Connects to `entry`, the server named `server` in the configuration,
/// and publishes `Ready` or `Failed` on `state`, giving each attempt
/// `deadline`. Reuses a fresh retained catalog across reconnects when
/// protocol, destination, credentials, and change-notification state allow.
pub(crate) async fn run(
    server: String,
    entry: Destination,
    deadline: Duration,
    state: watch::Sender<State>,
    pool: Arc<Pool>,
    conn_key: ConnKey,
) {
    let mut http = None;
    let mut failures = 0;
    let destination_id = entry.identity();
    let era_key = entry.era_key(&conn_key.fingerprint);
    let clock = Arc::clone(pool.clock());
    loop {
        let (gate_tx, gate_rx) = watch::channel(StartupGate::Active);
        let guard = StartupGuard::new(gate_tx);
        let session = Arc::new(Session::default());
        session.bind_pool(Arc::clone(&pool), conn_key.clone());
        let remembered = pool.era(&era_key);
        let lifecycle = match remembered {
            Some(Era::Modern) => ClientLifecycleMode::Discover {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            },
            Some(Era::Legacy) => ClientLifecycleMode::Initialize,
            None => ClientLifecycleMode::Auto {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
                legacy_version: None,
            },
        };
        let start = async {
            let config = session.clone();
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
            .map_err(|e| {
                // Re-probe era on mismatch for future attempts.
                if remembered.is_some() {
                    pool.clear_era(&era_key);
                }
                format!("the MCP handshake failed: {}", handshake_cause(&e))
            })?;
            guard.disarm();
            // A failed refresh must not silently republish expired definitions.
            let cache = service
                .response_cache_config()
                .await
                .with_serve_stale_on_error(false);
            service.set_response_cache_config(cache).await;
            let info = service
                .peer()
                .peer_info()
                .ok_or("MCP server did not provide a protocol version")?
                .clone();
            let modern = !info.protocol_version.has_initialize();
            pool.set_era(
                era_key.clone(),
                if modern { Era::Modern } else { Era::Legacy },
            );

            // Start the subscription before initial catalog reuse/list so
            // acknowledgment never triggers a redundant double `tools/list`.
            let peer = service.peer().clone();
            let list_changed = Session::supports_list_changed(&peer);
            let mut sub_task = if list_changed {
                let (ack_tx, ack_rx) = oneshot::channel();
                let sub_session = Arc::clone(&session);
                let sub_peer = peer.clone();
                let task = tokio::spawn(async move {
                    sub_session
                        .listen_with_ack(&sub_peer, deadline, Some(ack_tx))
                        .await;
                });
                let guard = SubGuard(Some(task));
                let _ = ack_rx.await;
                guard
            } else {
                SubGuard(None)
            };

            let ready = if let Some(retained) = pool.take_fresh_catalog(
                &conn_key,
                &destination_id,
                &info.protocol_version,
                list_changed,
                false,
            ) {
                Ready::new(
                    retained.tools,
                    peer,
                    session.clone(),
                    session.generation(),
                    retained.freshness,
                    Arc::clone(&clock),
                )
            } else {
                let (fresh, retained) = list_ready(
                    &server,
                    &destination_id,
                    conn_key.fingerprint,
                    service.peer(),
                    session.clone(),
                    Arc::clone(&clock),
                )
                .await?;
                if let Some(cat) = retained {
                    pool.store_catalog(&conn_key, cat);
                }
                fresh
            };
            Ok::<_, String>((service, ready, sub_task.0.take()))
        };
        let reason = match tokio::time::timeout(deadline, start).await {
            Ok(Ok((service, ready, sub_task))) => {
                failures = 0;
                let maintenance = maintain_catalog(
                    &server,
                    &destination_id,
                    &conn_key,
                    &pool,
                    ready,
                    &state,
                    deadline,
                );
                let ended = tokio::select! {
                    () = maintenance => unreachable!(),
                    _ = service.waiting() => "MCP connection closed".to_owned(),
                    () = session.reconnect.notified() => {
                        session.retire();
                        if let Some(t) = sub_task {
                            t.abort();
                        }
                        state.send_replace(State::Starting);
                        tokio::time::sleep(retry_delay(0)).await;
                        continue;
                    }
                };
                session.retire();
                if let Some(t) = sub_task {
                    t.abort();
                }
                ended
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
    use crate::cache::RealClock;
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
        let clock: Arc<dyn Clock> = Arc::new(RealClock::new());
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
        let list = || {
            list_ready(
                "demo",
                "dest",
                [0; 32],
                service.peer(),
                session.clone(),
                Arc::clone(&clock),
            )
        };
        let (old, ()) = tokio::join!(list(), answer(&mut io, "old"));
        let (mut old, _) = old.unwrap();
        let expiry = old.expires.replace(clock.now());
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
                tokio::task::yield_now().await;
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
            let (new, _) = new.unwrap();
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
