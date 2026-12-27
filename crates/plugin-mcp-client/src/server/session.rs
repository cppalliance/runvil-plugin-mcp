//! Per-connection session signals, SSE retry policy, client handler, and
//! modern tool-list subscription loop.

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

/// A separate signal for each connection so late responses cannot retire its replacement.
#[derive(Debug, Default)]
pub(super) struct Session {
    expired: AtomicBool,
    legacy_http: AtomicBool,
    pub(super) reconnect: Notify,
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

    pub(super) async fn listen(&self, peer: &Peer<RoleClient>, deadline: Duration) {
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
            assert_eq!(session.generation(), 2);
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
            assert_eq!(session.generation(), 2);
            assert!(!service.is_closed());
        })
        .await
        .unwrap();
    }
}
