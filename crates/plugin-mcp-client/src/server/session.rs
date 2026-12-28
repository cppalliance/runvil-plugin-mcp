//! Per-connection session signals, SSE retry policy, client handler, and
//! modern tool-list subscription loop.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rmcp::model::{
    ClientCapabilities, ClientConfig, Implementation, ProtocolVersion, ServerNotification,
    SubscriptionFilter,
};
use rmcp::service::{NotificationContext, Peer, RoleClient, SubscriptionEnd};
use rmcp::transport::common::client_side_sse::SseRetryPolicy;
use rmcp::{ClientHandler, ServiceError};
use tokio::sync::Notify;

use super::retry_delay;
use crate::cache::{ConnKey, Pool};

/// A separate signal for each connection so late responses cannot retire its replacement.
#[derive(Debug, Default)]
pub(super) struct Session {
    expired: AtomicBool,
    legacy_http: AtomicBool,
    retired: AtomicBool,
    pub(super) reconnect: Notify,
    changes: AtomicUsize,
    pool_link: std::sync::OnceLock<(Arc<Pool>, ConnKey)>,
}

// Only the initialization-based protocol can resume SSE via Last-Event-ID.
// On modern HTTP the listen loop must see EOF and issue a fresh POST.
impl SseRetryPolicy for Session {
    fn retry(&self, attempts: usize) -> Option<Duration> {
        (!self.retired.load(Ordering::Acquire) && self.legacy_http.load(Ordering::Acquire))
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
        if self.retired.load(Ordering::Acquire) {
            return;
        }
        self.changes.fetch_add(1, Ordering::Release);
        if let Some((pool, key)) = self.pool_link.get() {
            pool.mark_catalog_gap(key, false);
        }
    }
}

impl Session {
    pub(super) fn bind_pool(&self, pool: Arc<Pool>, key: ConnKey) {
        let _ = self.pool_link.set((pool, key));
    }

    pub(super) fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }

    pub(super) fn is_expired(&self) -> bool {
        self.expired.load(Ordering::Acquire)
    }

    pub(super) fn expire(&self) {
        // Dispatch can run before the connection task next polls its notification.
        self.expired.store(true, Ordering::Release);
        self.reconnect.notify_one();
    }

    pub(super) fn mark_legacy_http(&self) {
        self.legacy_http.store(true, Ordering::Release);
    }

    pub(super) fn generation(&self) -> usize {
        self.changes.load(Ordering::Acquire)
    }

    pub(super) fn supports_list_changed(peer: &Peer<RoleClient>) -> bool {
        peer.peer_info().is_some_and(|info| {
            !info.protocol_version.has_initialize()
                && info
                    .capabilities
                    .tools
                    .as_ref()
                    .and_then(|tools| tools.list_changed)
                    == Some(true)
        })
    }

    /// Drives the shared `tools/list_changed` subscription stream for one peer.
    /// Signals `first_ack` after the initial acknowledgment or refusal so
    /// initial catalog reuse avoids a redundant `tools/list`.
    pub(super) async fn listen_with_ack(
        &self,
        peer: &Peer<RoleClient>,
        deadline: Duration,
        mut first_ack: Option<tokio::sync::oneshot::Sender<bool>>,
    ) {
        if !Self::supports_list_changed(peer) {
            if let Some(tx) = first_ack.take() {
                let _ = tx.send(false);
            }
            return;
        }
        // This loop belongs to one peer. Losing the stream must never
        // restart that peer or interrupt another operation in progress.
        let mut failures = 0;
        let mut initial = true;
        loop {
            if self.retired.load(Ordering::Acquire) {
                if let Some(tx) = first_ack.take() {
                    let _ = tx.send(false);
                }
                return;
            }
            let filter = SubscriptionFilter::builder().tools_list_changed().build();
            match tokio::time::timeout(deadline, peer.listen(filter)).await {
                Ok(Ok(mut stream)) => {
                    if stream.acknowledged().tools_list_changed != Some(true) {
                        if let Some(tx) = first_ack.take() {
                            let _ = tx.send(false);
                        }
                        return;
                    }
                    if let Some(tx) = first_ack.take() {
                        let _ = tx.send(true);
                    }
                    if !initial {
                        // A reopened subscription may have missed changes while
                        // down; invalidate so the next demand refreshes once.
                        self.invalidate_listing(peer, true).await;
                    }
                    initial = false;
                    let opened = Instant::now();
                    let retry = loop {
                        match stream.next().await {
                            Ok(Some(ServerNotification::ToolListChangedNotification(_))) => {
                                if !self.retired.load(Ordering::Acquire) {
                                    self.invalidate_listing(peer, false).await;
                                }
                            }
                            Ok(Some(_)) => {}
                            Ok(None) => {
                                break !self.retired.load(Ordering::Acquire)
                                    && !matches!(stream.end(), Some(SubscriptionEnd::Cancelled));
                            }
                            Err(e) => {
                                break !self.retired.load(Ordering::Acquire)
                                    && !subscription_refused(&e);
                            }
                        }
                    };
                    if !self.retired.load(Ordering::Acquire) {
                        self.invalidate_listing(peer, true).await;
                    }
                    if !retry {
                        return;
                    }
                    // Repeated short-lived streams back off even when the
                    // server acknowledged every request.
                    if opened.elapsed() >= Duration::from_secs(60) {
                        failures = 0;
                    }
                }
                Ok(Err(e)) if subscription_refused(&e) => {
                    if let Some(tx) = first_ack.take() {
                        let _ = tx.send(false);
                    }
                    return;
                }
                _ => {
                    if let Some(tx) = first_ack.take() {
                        let _ = tx.send(false);
                    }
                }
            }
            if self.retired.load(Ordering::Acquire) {
                return;
            }
            tokio::time::sleep(retry_delay(failures)).await;
            failures = failures.saturating_add(1);
        }
    }

    #[cfg(test)]
    pub(super) async fn listen(&self, peer: &Peer<RoleClient>, deadline: Duration) {
        self.listen_with_ack(peer, deadline, None).await;
    }

    async fn invalidate_listing(&self, peer: &Peer<RoleClient>, gap: bool) {
        peer.clear_response_cache().await;
        self.changes.fetch_add(1, Ordering::Release);
        if let Some((pool, key)) = self.pool_link.get() {
            pool.mark_catalog_gap(key, gap);
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use rmcp::service::{ClientLifecycleMode, ClientServiceExt, RoleClient};
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream};

    use super::*;
    use crate::policy::DEFAULT_STARTUP as STARTUP_DEADLINE;

    pub(in crate::server) async fn request(
        io: &mut BufReader<DuplexStream>,
        method: &str,
    ) -> Value {
        let mut line = String::new();
        io.read_line(&mut line).await.unwrap();
        let value: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["method"], method);
        value
    }

    pub(in crate::server) async fn write(io: &mut BufReader<DuplexStream>, message: Value) {
        io.write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
    }

    pub(in crate::server) async fn connection(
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
            assert_eq!(session.generation(), 1);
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
            assert_eq!(session.generation(), 1);
            assert!(!service.is_closed());
        })
        .await
        .unwrap();
    }
}
