//! Admitted tool dispatch, result rendering, cooperative cancellation, and
//! sanitized RPC/handshake diagnostics.

use std::fmt::Write as _;
use std::future::Future;

use rmcp::ServiceError;
use rmcp::model::{
    CallToolRequest, CallToolRequestParams, CallToolResult, CancelledNotificationParam,
    ClientRequest, ContentBlock, JsonObject, RequestId, ResourceContents, ServerResult,
};
use rmcp::service::{ClientInitializeError, Peer, PeerRequestOptions, RoleClient};
use runvil_plugin_sdk::{ToolError as Error, ToolErrorKind as ErrorCode};
use serde_json::Value;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use super::seconds;
use crate::catalog::OpGuard;
use crate::policy::Permit;

/// What a content block this change does not know becomes. rmcp's content
/// types are `#[non_exhaustive]`, so a new kind reaches this text.
const UNSUPPORTED: &str = "[unsupported content omitted]";
const AUTH_REQUIRED: &str = "check the MCP server credentials and granted permissions";

/// Says what went wrong in the handshake from the error's kind alone: rmcp's
/// `Display` text for a transport failure carries the request URL, which may
/// hold an `${env:NAME}` value.
pub(super) fn handshake_cause(error: &ClientInitializeError) -> String {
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

/// Says what went wrong from the error's kind alone. rmcp's own `Display`
/// text for a transport failure carries the request URL, and an entry's URL
/// may hold an `${env:NAME}` value, so that text never reaches a reason.
pub(super) fn service_cause(error: &ServiceError) -> &'static str {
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
pub(crate) fn make_service_error(error: &ServiceError) -> Error {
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
pub(super) fn render(
    result: CallToolResult,
    format: Format,
    limit: usize,
) -> Result<String, Error> {
    let text = render_text(&result, format);
    render_answer(result, text, format, limit)
}

pub(super) fn render_text(result: &CallToolResult, format: Format) -> String {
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

pub(super) fn render_answer(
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
        Format::Structured => {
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

pub(super) async fn request(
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
pub(crate) struct Dispatch {
    pub(crate) runtime: Handle,
    pub(crate) peer: Peer<RoleClient>,
    pub(crate) permit: Permit,
    pub(crate) _op_guard: OpGuard,
}

pub(super) fn tool_request(name: String, arguments: JsonObject) -> ClientRequest {
    ClientRequest::CallToolRequest(CallToolRequest::new(
        CallToolRequestParams::new(name).with_arguments(arguments),
    ))
}

impl Dispatch {
    /// A dropped or timed-out call requests cancellation without blocking on
    /// the control queue. The typed RMCP read methods cancel on drop themselves.
    pub(crate) async fn call(
        self,
        name: String,
        arguments: JsonObject,
        format: Format,
    ) -> Result<String, Error> {
        let message = tool_request(name, arguments);
        self.execute(|peer, limit| async move {
            output(
                request(&peer, message, PeerRequestOptions::no_options()).await,
                format,
                limit,
            )
        })
        .await
    }

    /// One deadline per Lua operation, including all pages of a listing.
    pub(crate) async fn execute<F>(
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
            _op_guard,
        } = self;
        let timeout = permit.deadline;
        let operation = operation(peer, permit.result_bytes);
        let mut task = AbortOnDrop(runtime.spawn(async move {
            let _op_guard = _op_guard;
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
    use serde_json::json;

    use super::*;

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
}
