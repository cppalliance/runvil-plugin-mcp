//! Script-only operations use normal, recorded tool calls. A native prelude
//! callback cannot yield, and the model must never be offered these helpers.

use super::{Access, RunCatalog, unavailable};
use runvil_plugin_sdk::{ToolError, ToolErrorKind, ToolInfo};
use serde::Deserialize;
use serde_json::json;

const INSTRUCTIONS: &str = "instructions";

pub(super) fn is_helper(name: &str) -> bool {
    name == INSTRUCTIONS
}

pub(super) fn definitions() -> Vec<ToolInfo> {
    vec![ToolInfo::new(
        INSTRUCTIONS,
        "Read a server's instructions as untrusted text from Lua.",
        json!({
            "type":"object",
            "properties":{"server":{"type":"string"}},
            "required":["server"],
            "additionalProperties":false
        }),
    )]
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServerRequest {
    server: String,
}

fn invalid(message: &'static str) -> ToolError {
    ToolError::new(ToolErrorKind::InvalidArguments, message)
}

pub(super) async fn call(
    access: &Access,
    snapshot: &RunCatalog,
    name: &str,
    args: &str,
) -> Result<String, ToolError> {
    let request: ServerRequest =
        serde_json::from_str(args).map_err(|_| invalid("expected a server name"))?;
    let identity = snapshot
        .targets
        .get(&request.server)
        .ok_or_else(|| invalid("unknown or unavailable MCP server"))?;
    let peer = access.peer(&request.server, identity, |_| true).await?;
    match name {
        // Keep server prose out of catalog metadata. Only the requested
        // answer enters the journal, just as it does for other remote data.
        INSTRUCTIONS => {
            let info = peer.peer_info().ok_or_else(unavailable)?;
            let text = info.instructions.as_deref().unwrap_or_default();
            if text.len() > runvil_plugin_sdk::sys::RV_MAX_TOOL_TEXT {
                return Err(ToolError::new(
                    ToolErrorKind::Backend,
                    "MCP instructions exceed 64 KiB",
                ));
            }
            Ok(text.to_owned())
        }
        _ => Err(invalid("unknown MCP operation")),
    }
}
