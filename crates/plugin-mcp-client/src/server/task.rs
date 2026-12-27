//! Opt in on one Lua operation, not on the shared peer. Keep task IDs on
//! this peer: a server may treat them as bearer credentials.

use std::time::Duration;

use rmcp::model::{
    CallToolResult, CancelTaskParams, CancelTaskRequest, ClientCapabilities, ClientRequest,
    GetTaskParams, GetTaskRequest, JsonObject, RequestMetaObject, ServerResult, TASKS_EXTENSION_ID,
    TaskPayload, TaskStatus,
};
use rmcp::service::{Peer, PeerRequestOptions, RoleClient};
use runvil_plugin_sdk::{ToolError as Error, ToolErrorKind as ErrorCode};
use serde_json::Value;
use tokio::runtime::Handle;

use super::dispatch::{Format, make_service_error, render, render_answer, render_text, request};

fn options() -> PeerRequestOptions {
    let mut caps = ClientCapabilities::default();
    caps.extensions
        .get_or_insert_with(Default::default)
        .insert(TASKS_EXTENSION_ID.into(), JsonObject::new());
    // Options overlay the lifecycle metadata after RMCP sets its defaults.
    let mut meta = RequestMetaObject::new();
    meta.set_client_capabilities(caps);
    PeerRequestOptions::no_options().with_meta(meta)
}

fn failed(message: &'static str) -> Error {
    Error::new(ErrorCode::Backend, message)
}

struct Pending {
    peer: Peer<RoleClient>,
    id: String,
    active: bool,
    runtime: Handle,
}

impl Drop for Pending {
    fn drop(&mut self) {
        if self.active {
            let peer = self.peer.clone();
            let cancel = ClientRequest::CancelTaskRequest(CancelTaskRequest::new(
                CancelTaskParams::new(std::mem::take(&mut self.id)),
            ));
            // Acknowledgment is cooperative, not proof that the work stopped.
            // Never delay return from the caller's timeout or abort.
            self.runtime.spawn(async move {
                let _ =
                    tokio::time::timeout(Duration::from_secs(5), request(&peer, cancel, options()))
                        .await;
            });
        }
    }
}

pub(super) async fn call(
    peer: Peer<RoleClient>,
    message: ClientRequest,
    limit: usize,
) -> Result<String, Error> {
    let task = match request(&peer, message, options())
        .await
        .map_err(|e| make_service_error(&e))?
    {
        ServerResult::CallToolResult(result) => return render(result, Format::Structured, limit),
        ServerResult::CreateTaskResult(result) => result.task,
        ServerResult::InputRequiredResult(_) => {
            return Err(failed("MCP task requires interactive input"));
        }
        _ => return Err(failed("expected an MCP task or tool result")),
    };
    if task.task_id.is_empty()
        || task.task_id.len() > 4096
        || task.task_id.chars().any(char::is_control)
    {
        return Err(failed("invalid MCP task identifier"));
    }
    let mut pending = Pending {
        peer,
        id: task.task_id,
        active: !task.status.is_terminal(),
        runtime: Handle::current(),
    };
    match task.status {
        TaskStatus::Failed => return Err(failed("the MCP task failed")),
        TaskStatus::Cancelled => return Err(failed("the MCP task was cancelled")),
        TaskStatus::InputRequired => return Err(failed("MCP task requires interactive input")),
        TaskStatus::Working | TaskStatus::Completed => {}
        _ => return Err(failed("unknown MCP task status")),
    }
    let mut interval = task.poll_interval_ms;
    loop {
        // A completed seed still requires one tasks/get for the answer.
        if pending.active {
            tokio::time::sleep(Duration::from_millis(interval.unwrap_or(1000).max(100))).await;
        }
        let poll = ClientRequest::GetTaskRequest(GetTaskRequest::new(GetTaskParams::new(
            pending.id.clone(),
        )));
        let response = request(&pending.peer, poll, options())
            .await
            .map_err(|e| make_service_error(&e))?;
        let ServerResult::GetTaskResult(result) = response else {
            return Err(failed("unexpected MCP task status response"));
        };
        let detail = result.task;
        if !result.result_type.is_complete()
            || detail.task.task_id != pending.id
            || (!pending.active && detail.status() != TaskStatus::Completed)
        {
            return Err(failed("MCP task response did not match the request"));
        }
        pending.active = !detail.status().is_terminal();
        match detail.payload {
            TaskPayload::Working => interval = detail.task.poll_interval_ms,
            TaskPayload::Completed { result } => return finish(result, &pending.id, limit),
            TaskPayload::Failed { .. } => return Err(failed("the MCP task failed")),
            TaskPayload::Cancelled => return Err(failed("the MCP task was cancelled")),
            TaskPayload::InputRequired { .. } => {
                return Err(failed("MCP task requires interactive input"));
            }
            _ => return Err(failed("unknown MCP task status")),
        }
    }
}

fn finish(result: JsonObject, id: &str, limit: usize) -> Result<String, Error> {
    let result: CallToolResult = serde_json::from_value(Value::Object(result))
        .map_err(|_| failed("invalid completed MCP tool result"))?;
    if result
        .result_type
        .as_ref()
        .is_some_and(|kind| !kind.is_complete())
    {
        return Err(failed("expected a completed MCP tool result"));
    }
    // Inspect decoded values before serialization, including structured-only
    // errors. Never match the generated envelope keys against the handle.
    let text = render_text(&result, Format::Structured);
    if text.contains(id)
        || result
            .structured_content
            .as_ref()
            .is_some_and(|v| contains_id(v, id))
    {
        return Err(failed(
            "MCP task answer contained a private task identifier",
        ));
    }
    render_answer(result, text, Format::Structured, limit)
}

fn contains_id(value: &Value, id: &str) -> bool {
    match value {
        Value::String(text) => text.contains(id),
        Value::Object(fields) => fields
            .iter()
            .any(|(key, v)| key.contains(id) || contains_id(v, id)),
        Value::Array(items) => items.iter().any(|v| contains_id(v, id)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn inspect_decoded_answers_not_the_generated_json_keys() {
        let result = json!({"content":[{"type":"text","text":"done"}]});
        assert!(finish(result.as_object().unwrap().clone(), "text", 1024).is_ok());
        let id = "private\"key\\with-escapes";
        for is_error in [true, false] {
            let result = json!({"content":[],"isError":is_error,"structuredContent":{"data":[id]}});
            let error = finish(result.as_object().unwrap().clone(), id, 1024).unwrap_err();
            assert_eq!(
                error.message(),
                "MCP task answer contained a private task identifier"
            );
        }
    }
}
