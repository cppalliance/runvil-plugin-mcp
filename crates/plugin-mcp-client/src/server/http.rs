//! HTTP transport guard enforcing no redirects, URL-stripped errors,
//! sensitive task headers, and startup cancellation over one shared pool.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt as _;
use reqwest::header::{HeaderName, HeaderValue};
use rmcp::model::{ClientJsonRpcMessage, ClientRequest};
use rmcp::transport::common::client_side_sse::BoxedSseResponse;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
    StreamableHttpResponseLimits,
};
use tokio::sync::watch;

use super::session::Session;

/// Lifecycle state of the startup cancellation gate for one connection
/// attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StartupGate {
    Active,
    Cancelled,
    Disarmed,
}

/// Cancels any in-flight startup HTTP request or initialize SSE stream when
/// dropped before [`StartupGuard::disarm`] runs.
pub(super) struct StartupGuard(Option<watch::Sender<StartupGate>>);

impl StartupGuard {
    pub(super) fn new(tx: watch::Sender<StartupGate>) -> Self {
        Self(Some(tx))
    }

    pub(super) fn disarm(mut self) {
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

/// Builds a lazily pooled HTTP client scoped to one destination.
pub(super) fn build_client() -> Result<reqwest::Client, &'static str> {
    reqwest::Client::builder()
        .pool_max_idle_per_host(2)
        .pool_idle_timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()
        .map_err(|_| "the MCP HTTP client could not be initialized")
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
pub(super) struct HttpClient {
    pub(super) inner: reqwest::Client,
    pub(super) startup: watch::Receiver<StartupGate>,
    pub(super) session: Arc<Session>,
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
            self.session.mark_legacy_http();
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
