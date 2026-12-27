//! A recorded Lua call with both parts of one MCP result. The host chooses
//! how to decode a tool before dispatch, so text calls keep their original IDs.

use rmcp::model::JsonObject;
use runvil_plugin_sdk::{ToolError, ToolErrorKind, ToolInfo};
use serde::Deserialize;
use serde_json::json;

use crate::catalog::{Route, RunCatalog};

pub(super) const NAME: &str = "structured";
pub(super) const TASK: &str = "task";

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
    fn structured_and_task_reject_unknown_routes_and_missing_capabilities() {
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
