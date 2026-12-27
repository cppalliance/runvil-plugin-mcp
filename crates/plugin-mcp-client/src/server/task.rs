//! Only submission sends tools/call. A recovered job starts at tasks/get.
//! A remote ID is private to the peer or its encrypted receipt.

use std::path::PathBuf;
use std::time::Duration;

use rmcp::model::{
    CallToolResult, CancelTaskParams, CancelTaskRequest, ClientCapabilities, ClientRequest,
    GetTaskParams, GetTaskRequest, JsonObject, RequestMetaObject, ServerResult, TASKS_EXTENSION_ID,
    Task, TaskPayload, TaskStatus,
};
use rmcp::service::{Peer, PeerRequestOptions, RoleClient};
use runvil_plugin_sdk::{ToolError as Error, ToolErrorKind as ErrorCode};
use serde_json::Value;
use tokio::runtime::Handle;

use super::dispatch::{
    Dispatch, Format, make_service_error, render, render_answer, render_text, request, tool_request,
};
use crate::receipt::{Lease, Receipt, now_ms};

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
    cancel_on_drop: Option<Handle>,
}

impl Drop for Pending {
    fn drop(&mut self) {
        if self.active
            && let Some(runtime) = &self.cancel_on_drop
        {
            let peer = self.peer.clone();
            let cancel = ClientRequest::CancelTaskRequest(CancelTaskRequest::new(
                CancelTaskParams::new(std::mem::take(&mut self.id)),
            ));
            // Acknowledgment is cooperative, not proof that the work stopped.
            // Never delay return from the caller's timeout or abort.
            runtime.spawn(async move {
                let _ =
                    tokio::time::timeout(Duration::from_secs(5), request(&peer, cancel, options()))
                        .await;
            });
        }
    }
}

pub(crate) struct Storage {
    pub(crate) dir: PathBuf,
    pub(crate) server: String,
    pub(crate) binding: [u8; 32],
}

fn expiry(task: &Task) -> Result<u64, Error> {
    const DAY_MS: u64 = 86_400_000;
    let created = task
        .created_at
        .parse::<jiff::Timestamp>()
        .ok()
        .and_then(|t| u64::try_from(t.as_millisecond()).ok())
        .ok_or_else(|| failed("invalid MCP task creation time"))?;
    let now = now_ms()?;
    let lifetime = task.ttl_ms.unwrap_or(DAY_MS).min(DAY_MS);
    Ok(created.min(now).saturating_add(lifetime))
}

pub(crate) async fn submit(
    dispatch: Dispatch,
    name: String,
    arguments: JsonObject,
    storage: Option<Storage>,
) -> Result<String, Error> {
    dispatch
        .execute(|peer, limit| submit_once(peer, name, arguments, storage, limit))
        .await
}

async fn submit_once(
    peer: Peer<RoleClient>,
    name: String,
    arguments: JsonObject,
    storage: Option<Storage>,
    limit: usize,
) -> Result<String, Error> {
    // Fail a bad storage configuration or an inadequate result budget
    // before submitting any work. Immediate results release the reservation.
    let reservation = if let Some(storage) = storage {
        let lease = tokio::task::block_in_place(|| Lease::reserve(&storage.dir))?;
        let answer = serde_json::json!({"reference":lease.reference()}).to_string();
        if answer.len() > limit {
            return Err(crate::policy::oversized(limit));
        }
        Some((storage, lease, answer))
    } else {
        None
    };
    let message = tool_request(name.clone(), arguments);
    let mut task = match request(&peer, message, options())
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
        id: std::mem::take(&mut task.task_id),
        active: !task.status.is_terminal(),
        cancel_on_drop: Some(Handle::current()),
    };
    match task.status {
        TaskStatus::Failed => return Err(failed("the MCP task failed")),
        TaskStatus::Cancelled => return Err(failed("the MCP task was cancelled")),
        TaskStatus::InputRequired => return Err(failed("MCP task requires interactive input")),
        TaskStatus::Working | TaskStatus::Completed => {}
        _ => return Err(failed("unknown MCP task status")),
    }
    let interval = task.poll_interval_ms.unwrap_or(1000);
    if let Some((storage, mut lease, answer)) = reservation {
        let expires_ms = expiry(&task)?;
        if expires_ms <= now_ms()? {
            return Err(failed("MCP task receipt expired"));
        }
        let receipt = Receipt {
            id: pending.id.clone(),
            server: storage.server,
            tool: name,
            binding: storage.binding,
            expires_ms,
            poll_ms: interval,
            completed: !pending.active,
        };
        tokio::task::block_in_place(|| lease.save(&receipt)).map_err(|_| {
            failed("MCP job accepted but receipt save failed; check remote state before retrying")
        })?;
        pending.cancel_on_drop = None;
        return Ok(answer);
    }
    poll(pending, interval, limit, None).await
}

pub(crate) async fn resume(
    dispatch: Dispatch,
    lease: Lease,
    receipt: Receipt,
) -> Result<String, Error> {
    dispatch
        .execute(|peer, limit| {
            let pending = Pending {
                peer,
                id: receipt.id,
                active: !receipt.completed,
                // A later run can keep polling after a timeout or interruption.
                cancel_on_drop: None,
            };
            poll(
                pending,
                receipt.poll_ms,
                limit,
                Some((lease, receipt.expires_ms)),
            )
        })
        .await
}

async fn poll(
    mut pending: Pending,
    mut interval: u64,
    limit: usize,
    mut stored: Option<(Lease, u64)>,
) -> Result<String, Error> {
    loop {
        // A completed seed still requires one tasks/get for the answer.
        let mut delay = if pending.active { interval.max(100) } else { 0 };
        if let Some((_, expires)) = &stored {
            delay = delay.min(expires.saturating_sub(now_ms()?));
        }
        if delay != 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        if let Some((lease, expires)) = &mut stored
            && *expires <= now_ms()?
        {
            tokio::task::block_in_place(|| lease.remove())?;
            return Err(failed("MCP task receipt expired"));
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
        if let Some((lease, expires)) = &mut stored {
            if pending.active {
                *expires = (*expires).min(expiry(&detail.task)?);
            } else {
                tokio::task::block_in_place(|| lease.remove())?;
            }
        }
        match detail.payload {
            TaskPayload::Working => interval = detail.task.poll_interval_ms.unwrap_or(1000),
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
