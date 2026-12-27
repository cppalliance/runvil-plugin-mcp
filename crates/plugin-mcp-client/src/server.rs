//! One configured server: its connection task, HTTP transport guard, state,
//! the tools it listed, and the `tools/call` requests that go to it.

mod task;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures_util::StreamExt as _;
use reqwest::header::{HeaderName, HeaderValue};
use rmcp::model::{
    CallToolRequest, CallToolRequestParams, CallToolResult, CancelledNotificationParam,
    ClientCapabilities, ClientConfig, ClientJsonRpcMessage, ClientRequest, ContentBlock,
    Implementation, JsonObject, PaginatedRequestParams, ProtocolVersion, RequestId,
    ResourceContents, ServerNotification, ServerResult, SubscriptionFilter,
};
use rmcp::service::{
    ClientInitializeError, ClientLifecycleMode, ClientServiceExt, NotificationContext, Peer,
    PeerRequestOptions, RoleClient, SubscriptionEnd,
};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::common::client_side_sse::{BoxedSseResponse, SseRetryPolicy};
use rmcp::transport::streamable_http_client::{
    StreamableHttpClient, StreamableHttpClientTransportConfig, StreamableHttpError,
    StreamableHttpPostResponse, StreamableHttpResponseLimits,
};
use rmcp::{ClientHandler, ServiceError};
use runvil_plugin_sdk::{ToolError as Error, ToolErrorKind as ErrorCode, ToolInfo};
use serde_json::Value;
use tokio::runtime::Handle;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;

use crate::entry::Destination;
use crate::policy::{Permit, Policy};

/// Maximum `tools/list` pages accepted from one MCP server.
pub(super) const MAX_LIST_PAGES: usize = 64;

/// Maximum tools accepted from one MCP server across all pages.
const MAX_TOOLS: usize = 1_000;

/// Maximum serialized size in bytes of one server's full tool listing.
const MAX_CATALOG_BYTES: usize = 2 * 1024 * 1024;

/// What a content block this change does not know becomes. rmcp's content
/// types are `#[non_exhaustive]`, so a new kind reaches this text.
const UNSUPPORTED: &str = "[unsupported content omitted]";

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
            Self::Ready(ready) => ready.session.expired.load(Ordering::Acquire),
            Self::Failed(_) => false,
        }
    }
}

/// A separate signal for each connection so late responses cannot retire its replacement.
#[derive(Debug, Default)]
struct Session {
    expired: AtomicBool,
    legacy_http: AtomicBool,
    reconnect: Notify,
    changes: AtomicUsize,
}

// Only the initialization-based protocol can resume SSE via Last-Event-ID.
// On modern HTTP the listen loop must see EOF and issue a fresh POST.
impl SseRetryPolicy for Session {
    fn retry(&self, attempts: usize) -> Option<Duration> {
        self.legacy_http
            .load(Ordering::Acquire)
            .then(|| retry_delay(attempts.try_into().unwrap_or(u32::MAX)))
    }
}

fn subscription_refused(error: &ServiceError) -> bool {
    error.auth_challenge().is_some()
        || matches!(
            error,
            ServiceError::McpError(_)
                | ServiceError::Cancelled { .. }
                | ServiceError::UnexpectedResponse
        )
}

impl ClientHandler for Session {
    fn get_info(&self) -> ClientConfig {
        // Advertise only capabilities this headless client can service.
        ClientConfig::new(
            ClientCapabilities::default(),
            Implementation::new("Runvil", env!("CARGO_PKG_VERSION")),
        )
        .with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE)
    }

    async fn on_tool_list_changed(&self, _: NotificationContext<RoleClient>) {
        // Legacy servers send this directly, without a subscription.
        self.changes.fetch_add(1, Ordering::Release);
    }
}

impl Session {
    fn expire(&self) {
        // Dispatch can run before the connection task next polls its notification.
        self.expired.store(true, Ordering::Release);
        self.reconnect.notify_one();
    }

    async fn listen(&self, peer: &Peer<RoleClient>, deadline: Duration) {
        let Some(info) = peer.peer_info() else { return };
        if info.protocol_version.has_initialize()
            || info
                .capabilities
                .tools
                .as_ref()
                .and_then(|tools| tools.list_changed)
                != Some(true)
        {
            return;
        }
        // This loop belongs to one peer. Losing the stream must never
        // restart that peer or interrupt another operation in progress.
        let mut failures = 0;
        loop {
            let filter = SubscriptionFilter::builder().tools_list_changed().build();
            match tokio::time::timeout(deadline, peer.listen(filter)).await {
                Ok(Ok(mut stream)) => {
                    if stream.acknowledged().tools_list_changed != Some(true) {
                        return;
                    }
                    // Cover changes between listing and acknowledgment, including
                    // those missed while the previous subscription was down.
                    self.invalidate_listing(peer).await;
                    let opened = Instant::now();
                    let retry = loop {
                        match stream.next().await {
                            Ok(Some(ServerNotification::ToolListChangedNotification(_))) => {
                                self.changes.fetch_add(1, Ordering::Release);
                            }
                            Ok(Some(_)) => {}
                            Ok(None) => {
                                break !matches!(stream.end(), Some(SubscriptionEnd::Cancelled));
                            }
                            Err(e) => break !subscription_refused(&e),
                        }
                    };
                    self.invalidate_listing(peer).await;
                    if !retry {
                        return;
                    }
                    // Repeated short-lived streams back off even when the
                    // server acknowledged every request.
                    if opened.elapsed() >= Duration::from_mins(1) {
                        failures = 0;
                    }
                }
                Ok(Err(e)) if subscription_refused(&e) => return,
                _ => {}
            }
            tokio::time::sleep(retry_delay(failures)).await;
            failures = failures.saturating_add(1);
        }
    }

    async fn invalidate_listing(&self, peer: &Peer<RoleClient>) {
        peer.clear_response_cache().await;
        self.changes.fetch_add(1, Ordering::Release);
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
    pub(crate) fn mark_used(&self) {
        self.used.store(true, Ordering::Release);
    }

    pub(crate) fn invalidated(&self) -> bool {
        self.generation != self.session.changes.load(Ordering::Acquire)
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
    pub(crate) start: Arc<tokio::sync::Notify>,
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

/// Lifecycle state of the startup cancellation gate for one connection
/// attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StartupGate {
    Active,
    Cancelled,
    Disarmed,
}

/// Cancels any in-flight startup HTTP request or initialize SSE stream when
/// dropped before [`StartupGuard::disarm`] runs.
struct StartupGuard(Option<watch::Sender<StartupGate>>);

impl StartupGuard {
    fn disarm(mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(StartupGate::Disarmed);
        }
    }
}

impl Drop for StartupGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(StartupGate::Cancelled);
        }
    }
}

/// Resolves only when `rx` transitions to [`StartupGate::Cancelled`]; pends
/// forever once disarmed or closed so post-handshake traffic is never aborted.
async fn wait_cancelled(mut rx: watch::Receiver<StartupGate>) {
    let settled = rx
        .wait_for(|state| *state != StartupGate::Active)
        .await
        .map(|s| *s);
    match settled {
        Ok(StartupGate::Cancelled) => {}
        _ => std::future::pending::<()>().await,
    }
}

/// Strips request URLs from `reqwest::Error` before `rmcp` logs or wraps it.
fn scrub_error(error: StreamableHttpError<reqwest::Error>) -> StreamableHttpError<reqwest::Error> {
    match error {
        StreamableHttpError::Client(client) => StreamableHttpError::Client(client.without_url()),
        other => other,
    }
}

/// `StreamableHttpClient` wrapper enforcing no redirects, URL-stripped errors,
/// and startup cancellation over one shared `reqwest::Client`.
#[derive(Clone)]
struct HttpClient {
    inner: reqwest::Client,
    startup: watch::Receiver<StartupGate>,
    session: Arc<Session>,
}

impl HttpClient {
    async fn run_guarded<T, F>(&self, fut: F) -> Result<T, StreamableHttpError<reqwest::Error>>
    where
        F: Future<Output = Result<T, StreamableHttpError<reqwest::Error>>>,
    {
        let gate = *self.startup.borrow();
        let result = match gate {
            StartupGate::Disarmed => fut.await.map_err(scrub_error),
            StartupGate::Cancelled => Err(StreamableHttpError::TransportChannelClosed),
            StartupGate::Active => {
                let cancelled = wait_cancelled(self.startup.clone());
                tokio::select! {
                    biased;
                    () = cancelled => Err(StreamableHttpError::TransportChannelClosed),
                    res = fut => res.map_err(scrub_error),
                }
            }
        };
        if matches!(result, Err(StreamableHttpError::SessionExpired)) {
            // Reconnect for future calls. The failed request still gets its error.
            self.session.expire();
        }
        result
    }

    fn guard_post(&self, response: StreamableHttpPostResponse) -> StreamableHttpPostResponse {
        match response {
            StreamableHttpPostResponse::Sse(stream, id) => {
                StreamableHttpPostResponse::Sse(self.guard_sse(stream), id)
            }
            other => other,
        }
    }

    /// Wraps an SSE stream returned during startup so dropping [`StartupGuard`]
    /// drops the inner HTTP stream and closes its TCP socket immediately.
    fn guard_sse(&self, stream: BoxedSseResponse) -> BoxedSseResponse {
        if *self.startup.borrow() == StartupGate::Disarmed {
            return stream;
        }
        let startup = self.startup.clone();
        futures_util::stream::unfold((stream, startup), |(mut stream, startup)| async move {
            let gate = *startup.borrow();
            match gate {
                StartupGate::Disarmed => stream.next().await.map(|item| (item, (stream, startup))),
                StartupGate::Cancelled => None,
                StartupGate::Active => {
                    let cancelled = wait_cancelled(startup.clone());
                    tokio::select! {
                        biased;
                        () = cancelled => None,
                        item = stream.next() => item.map(|item| (item, (stream, startup))),
                    }
                }
            }
        })
        .boxed()
    }
}

impl StreamableHttpClient for HttpClient {
    type Error = reqwest::Error;

    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        self.post_message_with_response_limits(
            uri,
            message,
            session_id,
            auth_header,
            custom_headers,
            StreamableHttpResponseLimits::default(),
        )
        .await
    }

    async fn post_message_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        max_sse_event_size: usize,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        let mut limits = StreamableHttpResponseLimits::default();
        limits.max_sse_event_size = max_sse_event_size;
        self.post_message_with_response_limits(
            uri,
            message,
            session_id,
            auth_header,
            custom_headers,
            limits,
        )
        .await
    }

    async fn post_message_with_response_limits(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        mut custom_headers: HashMap<HeaderName, HeaderValue>,
        limits: StreamableHttpResponseLimits,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        if matches!(&message, ClientJsonRpcMessage::Request(r)
            if matches!(r.request, ClientRequest::InitializeRequest(_)))
        {
            self.session.legacy_http.store(true, Ordering::Release);
        }
        // RMCP routes task polls and cancellation with the private ID in Mcp-Name.
        if let Some(name) = custom_headers.get_mut(&HeaderName::from_static("mcp-name")) {
            name.set_sensitive(true);
        }
        self.run_guarded(self.inner.post_message_with_response_limits(
            uri,
            message,
            session_id,
            auth_header,
            custom_headers,
            limits,
        ))
        .await
        .map(|response| self.guard_post(response))
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(), StreamableHttpError<Self::Error>> {
        self.run_guarded(
            self.inner
                .delete_session(uri, session_id, auth_header, custom_headers),
        )
        .await
    }

    async fn get_stream(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<BoxedSseResponse, StreamableHttpError<Self::Error>> {
        self.run_guarded(self.inner.get_stream(
            uri,
            session_id,
            last_event_id,
            auth_header,
            custom_headers,
        ))
        .await
        .map(|s| self.guard_sse(s))
    }

    async fn get_stream_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        max_sse_event_size: usize,
    ) -> Result<BoxedSseResponse, StreamableHttpError<Self::Error>> {
        self.run_guarded(self.inner.get_stream_with_max_sse_event_size(
            uri,
            session_id,
            last_event_id,
            auth_header,
            custom_headers,
            max_sse_event_size,
        ))
        .await
        .map(|s| self.guard_sse(s))
    }
}

const AUTH_REQUIRED: &str = "check the MCP server credentials and granted permissions";

/// Says what went wrong in the handshake from the error's kind alone: rmcp's
/// `Display` text for a transport failure carries the request URL, which may
/// hold an `${env:NAME}` value.
fn handshake_cause(error: &ClientInitializeError) -> String {
    if error.auth_challenge().is_some() {
        return AUTH_REQUIRED.to_owned();
    }
    match error {
        ClientInitializeError::LegacyFallbackFailed { fallback, .. } => handshake_cause(fallback),
        ClientInitializeError::TransportError { context, .. } => {
            format!("the transport failed while {context}")
        }
        ClientInitializeError::ConnectionClosed(_) => "the server closed the connection".to_owned(),
        ClientInitializeError::JsonRpcError(_) => {
            "the server answered the handshake with an error".to_owned()
        }
        ClientInitializeError::NoCompatibleProtocolVersion { .. } => {
            "the server and this client share no protocol version".to_owned()
        }
        ClientInitializeError::Cancelled => "the handshake was canceled".to_owned(),
        _ => "the server returned an invalid discovery or initialization result".to_owned(),
    }
}

/// The wait before the next attempt after `failures` failed ones: one
/// second, doubling, at most a minute.
fn retry_delay(failures: u32) -> Duration {
    Duration::from_secs(1 << failures.min(6)).min(Duration::from_mins(1))
}

/// Preserve the server's original name and annotations until the run assigns an ID.
fn mcp_tool_info(namespace: &str, tool: rmcp::model::Tool) -> ToolInfo {
    let name = tool.name.into_owned();
    let annotations = tool.annotations;
    let title = tool.title.filter(|text| !text.is_empty()).or_else(|| {
        annotations
            .as_ref()
            .and_then(|a| a.title.clone())
            .filter(|text| !text.is_empty())
    });
    let description = tool
        .description
        .as_deref()
        .filter(|text| !text.is_empty())
        .or(title.as_deref())
        .unwrap_or(&name)
        .to_owned();
    let mut info = ToolInfo::new(
        name,
        description,
        Value::Object((*tool.input_schema).clone()),
    )
    .with_pack(namespace.to_owned());
    if let Some(title) = title {
        info = info.with_title(title);
    }
    if let Some(output_schema) = tool.output_schema {
        info = info.with_output_schema(Value::Object((*output_schema).clone()));
    }
    if let Some(annotations) = annotations {
        info = info
            .with_read_only_hint(annotations.read_only_hint)
            .with_destructive_hint(annotations.destructive_hint)
            .with_idempotent_hint(annotations.idempotent_hint)
            .with_open_world_hint(annotations.open_world_hint);
    }
    info
}

/// Apply the same limits to an original server listing and a restored one.
#[derive(Default)]
pub(crate) struct ListingBudget {
    pub(super) count: usize,
    bytes: usize,
}

impl ListingBudget {
    pub(crate) fn accept(&mut self, info: &ToolInfo) -> Result<(), &'static str> {
        if self.count >= MAX_TOOLS
            || info.name.is_empty()
            || info.name.chars().any(char::is_control)
            || info.description.is_empty()
            || info.description.len() > runvil_plugin_sdk::sys::RV_MAX_TOOL_TEXT
            || !info.input_schema.is_object()
            || info.input_schema.get("type").is_some_and(|t| t != "object")
            || info.output_schema.as_ref().is_some_and(|s| !s.is_object())
        {
            return Err("invalid or oversized MCP catalog");
        }
        let bytes = serde_json::to_vec(info)
            .map_err(|_| "invalid MCP tool")?
            .len();
        if bytes > runvil_plugin_sdk::sys::RV_MAX_TOOL_JSON - 128
            || self.bytes + bytes > MAX_CATALOG_BYTES
        {
            return Err("invalid or oversized MCP catalog");
        }
        self.bytes += bytes;
        self.count += 1;
        Ok(())
    }
}

async fn list_ready(
    namespace: &str,
    peer: &Peer<RoleClient>,
    session: Arc<Session>,
) -> Result<Ready, String> {
    let mut catalog = BTreeMap::new();
    let mut cursor = None;
    let mut seen = HashSet::new();
    let mut budget = ListingBudget::default();
    // A notification during pagination must also invalidate this generation.
    let mut generation = session.changes.load(Ordering::Acquire);
    let info = peer
        .peer_info()
        .ok_or("MCP server did not provide a protocol version")?;
    let modern = !info.protocol_version.has_initialize();
    // A documents or prompts server need not implement tools/list. Continue
    // probing older peers that report an entirely empty capabilities object.
    let caps = &info.capabilities;
    if caps.tools.is_none()
        && (caps.resources.is_some() || caps.prompts.is_some() || caps.completions.is_some())
    {
        return Ok(Ready {
            catalog,
            peer: peer.clone(),
            session,
            refresh: Arc::default(),
            generation,
            expires: None,
            single_use: false,
            used: AtomicBool::new(false),
        });
    }
    let mut expires: Option<Instant> = None;
    let mut single_use = false;
    for _ in 0..MAX_LIST_PAGES {
        let result = peer
            .list_tools(Some(PaginatedRequestParams::default().with_cursor(cursor)))
            .await
            .map_err(|e| format!("listing MCP tools failed: {}", service_cause(&e)))?;
        let current = session.changes.load(Ordering::Acquire);
        if generation != current {
            // Restart within the same page and time budgets. A cursor from
            // before the change cannot describe the new catalog reliably.
            peer.clear_response_cache().await;
            generation = current;
            catalog.clear();
            seen.clear();
            budget = ListingBudget::default();
            expires = None;
            single_use = false;
            cursor = None;
            continue;
        }
        // A snapshot is only as fresh as its earliest expiring page. Older
        // servers predate cache hints and keep their connection lifetime.
        match result.ttl_ms {
            Some(0) => single_use = true,
            None => single_use |= modern,
            Some(ms) => {
                let expiry =
                    Instant::now() + Duration::from_millis(ms).min(Duration::from_hours(24));
                expires = Some(expires.map_or(expiry, |old| old.min(expiry)));
            }
        }
        for tool in result.tools {
            let info = mcp_tool_info(namespace, tool);
            budget.accept(&info)?;
            if catalog.insert(info.name.clone(), Arc::new(info)).is_some() {
                return Err("duplicate MCP tool".into());
            }
        }
        let Some(next) = result.next_cursor else {
            return Ok(Ready {
                catalog,
                peer: peer.clone(),
                session,
                refresh: Arc::default(),
                generation,
                expires,
                single_use,
                used: AtomicBool::new(false),
            });
        };
        if !seen.insert(next.clone()) {
            return Err("repeated MCP cursor".into());
        }
        cursor = Some(next);
    }
    Err("too many MCP tool pages".into())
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
        let guard = StartupGuard(Some(gate_tx));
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
                        None => {
                            let client = reqwest::Client::builder()
                                .pool_max_idle_per_host(2)
                                .pool_idle_timeout(Duration::from_secs(30))
                                .redirect(reqwest::redirect::Policy::none())
                                .retry(reqwest::retry::never())
                                .build()
                                .map_err(|_| "the MCP HTTP client could not be initialized")?;
                            http.insert(client)
                        }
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

fn seconds(duration: Duration) -> String {
    let n = duration.as_secs();
    format!("{n} second{}", if n == 1 { "" } else { "s" })
}

/// Says what went wrong from the error's kind alone. rmcp's own `Display`
/// text for a transport failure carries the request URL, and an entry's URL
/// may hold an `${env:NAME}` value, so that text never reaches a reason.
fn service_cause(error: &ServiceError) -> &'static str {
    use rmcp::model::ErrorCode as Rpc;
    if error.auth_challenge().is_some() {
        return AUTH_REQUIRED;
    }
    match error {
        // Remote messages and error data may contain arguments or credentials.
        ServiceError::McpError(error) => match error.code {
            Rpc::INVALID_PARAMS => "the server rejected the request parameters",
            Rpc::METHOD_NOT_FOUND => "the server does not support this method",
            Rpc::UNSUPPORTED_PROTOCOL_VERSION => "the server rejected the MCP protocol version",
            Rpc::MISSING_REQUIRED_CLIENT_CAPABILITY => {
                "the server requires an unsupported client capability"
            }
            Rpc::HEADER_MISMATCH => "the MCP headers did not match the request",
            Rpc::INTERNAL_ERROR => "the server reported an internal error",
            _ => "the server answered with an error",
        },
        ServiceError::ResponseTooLarge { .. } => {
            "the server response exceeded the transport size limit"
        }
        ServiceError::ResponseDecode { .. } => "the server returned an invalid response",
        ServiceError::TransportSend(_) => "the request could not be sent to the server",
        ServiceError::TransportClosed => "the connection to the server closed",
        ServiceError::UnexpectedResponse => "the server answered with an unexpected response type",
        ServiceError::Cancelled { .. } => "the request was canceled",
        ServiceError::Timeout { .. } => "the request timed out",
        _ => "the request failed",
    }
}

/// Distinguish correctable arguments from server refusals and transport failures.
pub(super) fn make_service_error(error: &ServiceError) -> Error {
    let code = match error {
        ServiceError::McpError(e) if e.code == rmcp::model::ErrorCode::INVALID_PARAMS => {
            ErrorCode::InvalidArguments
        }
        ServiceError::McpError(_)
        | ServiceError::ResponseDecode { .. }
        | ServiceError::ResponseTooLarge { .. }
        | ServiceError::UnexpectedResponse => ErrorCode::Backend,
        _ if error.auth_challenge().is_some() => ErrorCode::Backend,
        _ => ErrorCode::Transport,
    };
    let text = match error {
        ServiceError::Timeout { timeout } => {
            format!("the MCP call did not finish within {}", seconds(*timeout))
        }
        other => format!("the MCP call failed: {}", service_cause(other)),
    };
    Error::new(code, text)
}

#[derive(Clone, Copy)]
pub(crate) enum Format {
    Text,
    Structured,
    Task,
}

fn output(
    response: Result<ServerResult, ServiceError>,
    format: Format,
    limit: usize,
) -> Result<String, Error> {
    match response.map_err(|e| make_service_error(&e))? {
        ServerResult::CallToolResult(result) => render(result, format, limit),
        _ => Err(Error::new(
            ErrorCode::Backend,
            "the MCP server answered a tool call with something other than a tool result",
        )),
    }
}

/// Joins a result's text blocks, embedded text resources, and placeholders
/// with blank lines (or `structured_content` when `content` is empty). An
/// `is_error` result becomes a backend error that carries the server's text.
fn render(result: CallToolResult, format: Format, limit: usize) -> Result<String, Error> {
    let text = render_text(&result, format);
    render_answer(result, text, format, limit)
}

fn render_text(result: &CallToolResult, format: Format) -> String {
    if result.content.is_empty()
        && (result.is_error == Some(true) || matches!(format, Format::Text))
    {
        result
            .structured_content
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default()
    } else {
        let mut out = String::new();
        for (i, block) in result.content.iter().enumerate() {
            if i > 0 {
                out.push_str("\n\n");
            }
            match block {
                ContentBlock::Text(text) => out.push_str(&text.text),
                ContentBlock::Image(image) => {
                    let _ = write!(out, "[image omitted: {}]", image.mime_type);
                }
                ContentBlock::Audio(audio) => {
                    let _ = write!(out, "[audio omitted: {}]", audio.mime_type);
                }
                ContentBlock::ResourceLink(link) => {
                    let _ = write!(out, "[resource: {}]", link.uri);
                }
                ContentBlock::Resource(embedded) => match &embedded.resource {
                    ResourceContents::TextResourceContents { text, .. } => out.push_str(text),
                    ResourceContents::BlobResourceContents { mime_type, .. } => {
                        let _ = write!(
                            out,
                            "[binary resource omitted: {}]",
                            mime_type.as_deref().unwrap_or("unknown type")
                        );
                    }
                    _ => out.push_str(UNSUPPORTED),
                },
                _ => out.push_str(UNSUPPORTED),
            }
        }
        out
    }
}

fn render_answer(
    result: CallToolResult,
    text: String,
    format: Format,
    limit: usize,
) -> Result<String, Error> {
    if text.len() > limit {
        return Err(crate::policy::oversized(limit));
    }
    if result.is_error == Some(true) {
        let message = if text.trim().is_empty() {
            "the MCP tool reported an error and gave no text".to_owned()
        } else {
            text
        };
        return Err(Error::new(ErrorCode::Backend, message));
    }
    match format {
        Format::Text => Ok(text),
        Format::Structured | Format::Task => {
            let mut fields = JsonObject::new();
            fields.insert("text".into(), Value::String(text));
            if let Some(data) = result.structured_content {
                fields.insert("structuredContent".into(), data);
            }
            let encoded = Value::Object(fields).to_string();
            if encoded.len() > limit {
                return Err(crate::policy::oversized(limit));
            }
            Ok(encoded)
        }
    }
}

/// A spawned call, aborted when the call awaiting it is dropped.
struct AbortOnDrop(JoinHandle<Result<String, Error>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Tells the server to drop a request when the task holding it is aborted or
/// hits its outer deadline, spawning the cancel notification in the
/// background so a stalled control queue cannot delay timeout return.
struct CancelOnDrop {
    armed: Option<(Peer<RoleClient>, RequestId)>,
    runtime: Handle,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some((peer, id)) = self.armed.take() {
            self.runtime.spawn(async move {
                // The connection may be gone already, which leaves nothing to tell.
                let _ = peer
                    .notify_cancelled(CancelledNotificationParam::new(Some(id), None))
                    .await;
            });
        }
    }
}

async fn request(
    peer: &Peer<RoleClient>,
    message: ClientRequest,
    options: PeerRequestOptions,
) -> Result<ServerResult, ServiceError> {
    let handle = peer.send_cancellable_request(message, options).await?;
    let mut guard = CancelOnDrop {
        armed: Some((handle.peer.clone(), handle.id.clone())),
        runtime: Handle::current(),
    };
    let response = handle.await_response().await;
    guard.armed = None;
    response
}

/// One admitted call bound to the current, validated peer.
pub(super) struct Dispatch {
    pub runtime: Handle,
    pub peer: Peer<RoleClient>,
    pub permit: Permit,
}

impl Dispatch {
    /// A dropped or timed-out call requests cancellation without blocking on
    /// the control queue. The typed RMCP read methods cancel on drop themselves.
    pub(super) async fn call(
        self,
        name: String,
        arguments: JsonObject,
        format: Format,
    ) -> Result<String, Error> {
        let message = ClientRequest::CallToolRequest(CallToolRequest::new(
            CallToolRequestParams::new(name).with_arguments(arguments),
        ));
        self.execute(|peer, limit| async move {
            if matches!(format, Format::Task) {
                return task::call(peer, message, limit).await;
            }
            output(
                request(&peer, message, PeerRequestOptions::no_options()).await,
                format,
                limit,
            )
        })
        .await
    }

    /// One deadline per Lua operation, including all pages of a listing.
    pub(super) async fn execute<F>(
        self,
        operation: impl FnOnce(Peer<RoleClient>, usize) -> F,
    ) -> Result<String, Error>
    where
        F: Future<Output = Result<String, Error>> + Send + 'static,
    {
        let Self {
            runtime,
            peer,
            permit,
        } = self;
        let timeout = permit.deadline;
        let operation = operation(peer, permit.result_bytes);
        let mut task = AbortOnDrop(runtime.spawn(async move {
            match tokio::time::timeout(timeout, operation).await {
                Ok(result) => permit.finish(result),
                Err(_) => Err(make_service_error(&ServiceError::Timeout { timeout })),
            }
        }));
        match (&mut task.0).await {
            Ok(outcome) => outcome,
            Err(_) => Err(Error::new(
                ErrorCode::Transport,
                "the MCP call task did not finish",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::DEFAULT_STARTUP as STARTUP_DEADLINE;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream};

    async fn request(io: &mut BufReader<DuplexStream>, method: &str) -> Value {
        let mut line = String::new();
        io.read_line(&mut line).await.unwrap();
        let value: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["method"], method);
        value
    }

    async fn write(io: &mut BufReader<DuplexStream>, message: Value) {
        io.write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn tool_changes_invalidate_cached_listings_in_both_protocol_eras() {
        for modern in [false, true] {
            tokio::time::timeout(Duration::from_secs(5), check_change(modern))
                .await
                .unwrap();
        }
    }

    async fn connection(
        modern: bool,
    ) -> (
        Arc<Session>,
        rmcp::service::RunningService<RoleClient, Arc<Session>>,
        BufReader<DuplexStream>,
    ) {
        let (client, server) = tokio::io::duplex(16 * 1024);
        let mut io = BufReader::new(server);
        let session = Arc::new(Session::default());
        let mode = if modern {
            ClientLifecycleMode::Discover {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            }
        } else {
            ClientLifecycleMode::Initialize
        };
        let handshake = async {
            let req = request(
                &mut io,
                if modern {
                    "server/discover"
                } else {
                    "initialize"
                },
            )
            .await;
            let mut result = if modern {
                json!({"resultType":"complete","supportedVersions":["2026-07-28"],"ttlMs":60000,"cacheScope":"public"})
            } else {
                json!({"protocolVersion":"2025-11-25","serverInfo":{"name":"test","version":"1"}})
            };
            result["capabilities"] = json!({"tools":{"listChanged":true}});
            write(
                &mut io,
                json!({"jsonrpc":"2.0","id":req["id"],"result":result}),
            )
            .await;
            if !modern {
                request(&mut io, "notifications/initialized").await;
            }
        };
        let (service, ()) = tokio::join!(
            session.clone().serve_with_lifecycle(client, mode),
            handshake
        );
        (session, service.unwrap(), io)
    }

    #[tokio::test]
    async fn refusal_after_subscription_acknowledgment_stops_the_listener() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (session, service, mut io) = connection(true).await;
            let server = async {
                let req = request(&mut io, "subscriptions/listen").await;
                write(
                    &mut io,
                    json!({"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged",
                    "params":{"_meta":{"io.modelcontextprotocol/subscriptionId":req["id"]},
                              "notifications":{"toolsListChanged":true}}}),
                )
                .await;
                write(
                    &mut io,
                    json!({"jsonrpc":"2.0","id":req["id"],
                    "error":{"code":-32601,"message":"subscription withdrawn"}}),
                )
                .await;
            };
            tokio::join!(session.listen(service.peer(), STARTUP_DEADLINE), server);
            assert_eq!(session.changes.load(Ordering::Acquire), 2);
            assert!(!service.is_closed());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn ended_subscription_reopens_on_the_same_peer_and_honors_refusal() {
        tokio::time::timeout(Duration::from_secs(8), async {
            let (session, service, mut io) = connection(true).await;
            let server = async {
                let first = request(&mut io, "subscriptions/listen").await;
                let meta = json!({"io.modelcontextprotocol/subscriptionId":first["id"]});
                write(
                    &mut io,
                    json!({"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged",
                    "params":{"_meta":meta,"notifications":{"toolsListChanged":true}}}),
                )
                .await;
                write(
                    &mut io,
                    json!({"jsonrpc":"2.0","id":first["id"],
                    "result":{"resultType":"complete","_meta":meta}}),
                )
                .await;
                let second = request(&mut io, "subscriptions/listen").await;
                assert_ne!(first["id"], second["id"]);
                assert_eq!(
                    first["params"]["notifications"],
                    second["params"]["notifications"]
                );
                write(
                    &mut io,
                    json!({"jsonrpc":"2.0","id":second["id"],
                    "error":{"code":-32601,"message":"no longer supported"}}),
                )
                .await;
            };
            tokio::join!(session.listen(service.peer(), STARTUP_DEADLINE), server);
            assert_eq!(session.changes.load(Ordering::Acquire), 2);
            assert!(!service.is_closed());
        })
        .await
        .unwrap();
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
            let before = session.changes.load(Ordering::Acquire);
            write(&mut io, json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":params})).await;
            while session.changes.load(Ordering::Acquire) == before {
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
                let before = session.changes.load(Ordering::Acquire);
                write(&mut io, json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":params})).await;
                while session.changes.load(Ordering::Acquire) == before {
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

    #[test]
    fn empty_title_and_description_fall_back_to_annotation_or_name() {
        let make = |value: Value| {
            let tool: rmcp::model::Tool = serde_json::from_value(value).unwrap();
            mcp_tool_info("demo", tool)
        };
        let named = make(json!({
            "name": "ping",
            "title": "",
            "inputSchema": {"type": "object"}
        }));
        assert_eq!(named.description, "ping");
        assert_eq!(named.title, None);

        let annotated = make(json!({
            "name": "ping",
            "title": "",
            "annotations": {"title": "Check health"},
            "inputSchema": {"type": "object"}
        }));
        assert_eq!(annotated.description, "Check health");
        assert_eq!(annotated.title.as_deref(), Some("Check health"));
        let mut budget = ListingBudget::default();
        assert!(budget.accept(&named).is_ok());
        let mut empty = named;
        empty.description.clear();
        assert!(budget.accept(&empty).is_err());
    }

    #[test]
    fn structured_calls_preserve_json_values_and_share_text_call_errors() {
        for data in [
            json!(null),
            json!(false),
            json!(42),
            json!("a"),
            json!([1, 2]),
            json!({"a":1}),
        ] {
            let result: CallToolResult = serde_json::from_value(json!({
                "content":[], "structuredContent":data, "_meta":{"private":"omitted"}
            }))
            .unwrap();
            assert_eq!(
                render(result.clone(), Format::Text, 1024).unwrap(),
                data.to_string()
            );
            let encoded = render(result, Format::Structured, 1024).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&encoded).unwrap(),
                json!({"text":"", "structuredContent":data})
            );
        }
        let failure = serde_json::from_value::<CallToolResult>(json!({
            "content":[{"type":"text","text":"failed"}], "isError":true
        }))
        .unwrap();
        for format in [Format::Text, Format::Structured] {
            let error = render(failure.clone(), format, 6).unwrap_err();
            assert_eq!(error.kind(), ErrorCode::Backend);
            assert_eq!(error.message(), "failed");
            let limited = render(failure.clone(), format, 5).unwrap_err();
            assert_eq!(limited.message(), "MCP result exceeds 5 bytes");
        }
    }

    #[test]
    fn protocol_errors_report_the_category_without_remote_details() {
        use rmcp::model::{ErrorCode as Rpc, ErrorData};
        for (code, kind, detail) in [
            (
                Rpc::INVALID_PARAMS,
                ErrorCode::InvalidArguments,
                "parameters",
            ),
            (Rpc::METHOD_NOT_FOUND, ErrorCode::Backend, "method"),
            (
                Rpc::MISSING_REQUIRED_CLIENT_CAPABILITY,
                ErrorCode::Backend,
                "capability",
            ),
            (
                Rpc::UNSUPPORTED_PROTOCOL_VERSION,
                ErrorCode::Backend,
                "protocol version",
            ),
            (Rpc::HEADER_MISMATCH, ErrorCode::Backend, "headers"),
            (Rpc::INTERNAL_ERROR, ErrorCode::Backend, "internal error"),
        ] {
            let rpc = ErrorData::new(
                code,
                "fixture-secret",
                Some(serde_json::json!({"key":"fixture-secret"})),
            );
            let error = output(Err(ServiceError::McpError(rpc)), Format::Text, 1).unwrap_err();
            assert_eq!(error.kind(), kind);
            assert!(error.message().contains(detail));
            assert!(!error.message().contains("fixture-secret"));
        }
    }

    #[tokio::test]
    async fn guarded_posts_honor_the_transport_json_limit() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}")
                .await
                .unwrap();
        });
        let (_guard, startup) = watch::channel(StartupGate::Active);
        let client = HttpClient {
            inner: reqwest::Client::builder().no_proxy().build().unwrap(),
            startup,
            session: Arc::default(),
        };
        let message = serde_json::from_value(serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/list"
        }))
        .unwrap();
        let mut limits = StreamableHttpResponseLimits::default();
        limits.max_json_response_size = 1;
        let result = client
            .post_message_with_response_limits(
                uri.into(),
                message,
                None,
                None,
                HashMap::new(),
                limits,
            )
            .await;
        assert!(matches!(
            result,
            Err(StreamableHttpError::ResponseBodyTooLarge { max_size: 1 })
        ));
        server.await.unwrap();
    }
}
