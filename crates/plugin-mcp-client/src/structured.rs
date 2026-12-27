//! A recorded Lua call with both parts of one MCP result. The host chooses
//! how to decode a tool before dispatch, so text calls keep their original IDs.

use crate::catalog::{Route, RunCatalog};
use rmcp::model::JsonObject;
use runvil_plugin_sdk::{Caller, ToolError, ToolErrorKind, ToolInfo};
use serde::Deserialize;
use serde_json::json;

pub(super) const NAME: &str = "structured";
pub(super) const TASK: &str = "task";

pub(super) fn is_helper(name: &str) -> bool {
    matches!(name, NAME | TASK)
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
    caller: Caller,
    helper: &str,
    args: &str,
) -> Result<(&'a Route, JsonObject), ToolError> {
    if !matches!(caller, Caller::Script) || !snapshot.has_helper(helper) {
        return Err(ToolError::new(
            ToolErrorKind::Backend,
            "structured MCP calls require Lua",
        ));
    }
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
    if helper == TASK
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn script_helper_rejects_model_calls_and_unknown_routes() {
        let mut catalog = RunCatalog::default();
        catalog
            .insert(
                "demo",
                &"a".repeat(64),
                ToolInfo::new("greet", "Greet", json!({})),
            )
            .unwrap();
        catalog.add_helpers(None).unwrap();
        let valid = r#"{"server":"demo","tool":"greet"}"#;
        assert!(resolve(&catalog, Caller::Model, NAME, valid).is_err());
        catalog.helpers.push(task_definition());
        assert!(resolve(&catalog, Caller::Model, TASK, valid).is_err());
        assert!(resolve(&catalog, Caller::Script, TASK, valid).is_err());
        assert!(
            resolve(&catalog, Caller::Script, NAME, valid)
                .unwrap()
                .1
                .is_empty()
        );
        for invalid in [
            r#"{"server":"other","tool":"greet"}"#,
            r#"{"server":"demo","tool":"structured"}"#,
            r#"{"server":"demo","tool":"greet","arguments":[]}"#,
        ] {
            assert!(resolve(&catalog, Caller::Script, NAME, invalid).is_err());
        }
    }
}
