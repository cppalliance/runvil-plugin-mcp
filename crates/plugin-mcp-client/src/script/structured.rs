//! A recorded Lua call with both parts of one MCP result. The host chooses
//! how to decode a tool before dispatch, so text calls keep their original IDs.

use rmcp::model::JsonObject;
use runvil_plugin_sdk::{ToolError, ToolErrorKind, ToolInfo};
use serde::Deserialize;
use serde_json::json;

use super::{Helper, failed, invalid};
use crate::catalog::{Access, Route, RunCatalog, unavailable};
use crate::profile;
use crate::receipt::Lease;
use crate::server::{Dispatch, Format, task};

pub(super) const NAME: &str = "structured";
pub(super) const TASK: &str = "task";
pub(super) const START: &str = "start_task";
pub(super) const RESUME: &str = "resume_task";

pub(super) fn start_definition() -> ToolInfo {
    let mut tool = definition();
    tool.name = START.into();
    tool.description = "Submit once from Lua. Return an immediate answer or a local reference for mcp/resume_task.".into();
    tool
}

pub(super) fn resume_definition() -> ToolInfo {
    ToolInfo::new(
        RESUME,
        "Poll an existing MCP job from Lua using its local reference.",
        json!({
            "type":"object",
            "properties":{"reference":{"type":"string","pattern":"^[0-9a-f]{32}$"}},
            "required":["reference"],
            "additionalProperties":false
        }),
    )
    .with_structured_output(true)
}

pub(super) fn task_definition() -> ToolInfo {
    let mut tool = definition();
    tool.name = TASK.to_owned();
    tool.description =
        "Call an MCP tool from Lua, poll a deferred answer and return text and structuredContent."
            .to_owned();
    tool
}

pub(super) fn definition() -> ToolInfo {
    ToolInfo::new(
        NAME,
        "Call one permitted MCP tool from Lua and return text and structuredContent.",
        json!({
            "type":"object",
            "properties":{
                "server":{"type":"string"},
                "tool":{"type":"string"},
                "arguments":{"type":"object"}
            },
            "required":["server","tool"],
            "additionalProperties":false
        }),
    )
    .with_structured_output(true)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    server: String,
    tool: String,
    #[serde(default)]
    arguments: JsonObject,
}

pub(super) fn resolve<'a>(
    snapshot: &'a RunCatalog,
    helper: &str,
    args: &str,
) -> Result<(&'a Route, JsonObject), ToolError> {
    let request: Request = serde_json::from_str(args).map_err(|_| {
        ToolError::new(
            ToolErrorKind::InvalidArguments,
            "expected server, tool and optional arguments object",
        )
    })?;
    let route = snapshot
        .lookup(&request.server, &request.tool)
        .ok_or_else(|| {
            ToolError::new(
                ToolErrorKind::InvalidArguments,
                "unknown or unavailable MCP namespace or tool",
            )
        })?;
    if helper != NAME
        && !snapshot
            .profiles
            .get(&route.namespace)
            .is_some_and(|p| p.tasks())
    {
        return Err(ToolError::new(
            ToolErrorKind::InvalidArguments,
            "the selected MCP server does not support this Tasks extension",
        ));
    }
    Ok((route, request.arguments))
}

async fn dispatch(
    access: &Access,
    route: &Route,
    tasks: bool,
    resources: &str,
) -> Result<Dispatch, ToolError> {
    let conn_key = route.conn_key.as_ref().ok_or_else(unavailable)?;
    access
        .dispatch(
            crate::catalog::DispatchTarget {
                namespace: &route.namespace,
                identity: &route.identity,
                conn_key,
                expected_gen: route.conn_gen,
                expected_epochs: (route.host_epoch, route.run_epoch),
            },
            resources,
            |ready| {
                (!tasks
                    || ready
                        .peer
                        .peer_info()
                        .is_some_and(|info| profile::supports_tasks(&info)))
                    && ready
                        .catalog
                        .get(&route.name)
                        .is_some_and(|info| info.input_schema == route.tool.input_schema)
            },
        )
        .await
}

pub(super) async fn call(
    access: &Access,
    snapshot: &RunCatalog,
    helper: Helper,
    args: &str,
    resources: &str,
) -> Result<String, ToolError> {
    let directory = || {
        access
            .servers
            .receipt_dir()
            .ok_or_else(|| failed("MCP task storage is disabled"))
    };
    if matches!(helper, Helper::ResumeTask) {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Resume {
            reference: String,
        }
        let request: Resume = serde_json::from_str(args)
            .map_err(|_| invalid("expected a local MCP task reference"))?;
        let dir = directory()?;
        let runtime = access.servers.runtime_handle().ok_or_else(unavailable)?;
        let (lease, receipt) = runtime
            .spawn_blocking(move || Lease::open(&dir, &request.reference))
            .await
            .map_err(|_| failed("could not open MCP task receipt"))??;
        let route = snapshot
            .lookup(&receipt.server, &receipt.tool)
            .ok_or_else(unavailable)?;
        if !snapshot
            .profiles
            .get(&receipt.server)
            .is_some_and(|p| p.tasks())
            || receipt.binding != access.task_binding(route)?
        {
            return Err(unavailable());
        }
        return task::resume(
            dispatch(access, route, true, resources).await?,
            lease,
            receipt,
        )
        .await;
    }

    let (route, arguments) = resolve(snapshot, helper.name(), args)?;
    if matches!(helper, Helper::Structured) {
        return dispatch(access, route, false, resources)
            .await?
            .call(route.name.clone(), arguments, Format::Structured)
            .await;
    }
    let storage = if matches!(helper, Helper::StartTask) {
        if !snapshot.has_helper(RESUME) {
            return Err(failed("MCP task resumption is unavailable"));
        }
        Some(task::Storage {
            dir: directory()?,
            server: route.namespace.clone(),
            binding: access.task_binding(route)?,
        })
    } else {
        None
    };
    task::submit(
        dispatch(access, route, true, resources).await?,
        route.name.clone(),
        arguments,
        storage,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn structured_and_task_reject_unknown_routes_and_missing_capabilities() {
        let mut catalog = RunCatalog::default();
        catalog
            .insert(
                "demo",
                &"a".repeat(64),
                None,
                ToolInfo::new("greet", "Greet", json!({})),
            )
            .unwrap();
        catalog.add_helpers(None).unwrap();
        let valid = r#"{"server":"demo","tool":"greet"}"#;
        assert!(resolve(&catalog, TASK, valid).is_err());
        assert!(resolve(&catalog, NAME, valid).unwrap().1.is_empty());
        for invalid in [
            r#"{"server":"other","tool":"greet"}"#,
            r#"{"server":"demo","tool":"structured"}"#,
            r#"{"server":"demo","tool":"greet","arguments":[]}"#,
        ] {
            assert!(resolve(&catalog, NAME, invalid).is_err());
        }
    }
}
