//! Script-only operations use normal, recorded tool calls. A native prelude
//! callback cannot yield, and the model must never be offered these helpers.

mod resources;

use super::{Access, RunCatalog, profile::Capabilities, server, unavailable};
use rmcp::model::{PaginatedRequestParams, ReadResourceRequestParams};
use rmcp::service::{Peer, RoleClient};
use runvil_plugin_sdk::{ToolError, ToolErrorKind, ToolInfo};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashSet;

const INSTRUCTIONS: &str = "instructions";
const RESOURCES: &str = "resources";
const TEMPLATES: &str = "resource_templates";
const READ: &str = "read_resource";
const MAX_ITEMS: usize = 4096;

pub(super) fn is_helper(name: &str) -> bool {
    matches!(name, INSTRUCTIONS | RESOURCES | TEMPLATES | READ)
}

pub(super) fn definitions() -> Vec<ToolInfo> {
    let server = json!({
        "type":"object",
        "properties":{"server":{"type":"string"}},
        "required":["server"],
        "additionalProperties":false
    });
    let mut read = server.clone();
    read["properties"]["uri"] = json!({"type":"string"});
    read["required"] = json!(["server", "uri"]);
    vec![
        ToolInfo::new(
            INSTRUCTIONS,
            "Read a server's instructions as untrusted text from Lua.",
            server.clone(),
        ),
        ToolInfo::new(
            RESOURCES,
            "List a server's resources in Lua.",
            server.clone(),
        )
        .with_structured_output(true),
        ToolInfo::new(
            TEMPLATES,
            "List a server's resource URI templates in Lua.",
            server,
        )
        .with_structured_output(true),
        ToolInfo::new(READ, "Read all parts of one MCP resource in Lua.", read)
            .with_structured_output(true),
    ]
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServerRequest {
    server: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadRequest {
    server: String,
    uri: String,
}

enum Operation {
    Instructions,
    Resources,
    Templates,
    Read(String),
}

impl Operation {
    fn parse(name: &str, args: &str) -> Result<(String, Self), ToolError> {
        match name {
            READ => {
                let request: ReadRequest = serde_json::from_str(args)
                    .map_err(|_| invalid("expected server and uri strings"))?;
                if request.uri.is_empty() || request.uri.chars().any(char::is_control) {
                    return Err(invalid("expected a resource URI"));
                }
                Ok((request.server, Self::Read(request.uri)))
            }
            _ => {
                let request: ServerRequest =
                    serde_json::from_str(args).map_err(|_| invalid("expected a server name"))?;
                let operation = match name {
                    INSTRUCTIONS => Self::Instructions,
                    RESOURCES => Self::Resources,
                    TEMPLATES => Self::Templates,
                    _ => return Err(invalid("unknown MCP operation")),
                };
                Ok((request.server, operation))
            }
        }
    }

    fn supported(&self, caps: &Capabilities) -> bool {
        match self {
            Self::Instructions => true,
            Self::Resources | Self::Templates | Self::Read(_) => caps.resources,
        }
    }

    async fn execute(self, peer: Peer<RoleClient>) -> Result<String, ToolError> {
        match self {
            // Only an explicit request puts server prose in the journal.
            Self::Instructions => {
                let info = peer.peer_info().ok_or_else(unavailable)?;
                let text = info.instructions.as_deref().unwrap_or_default();
                if text.len() > runvil_plugin_sdk::sys::RV_MAX_TOOL_TEXT {
                    return Err(failed("MCP instructions exceed 64 KiB"));
                }
                Ok(text.to_owned())
            }
            Self::Read(uri) => {
                let result = peer
                    .read_resource(ReadResourceRequestParams::new(uri))
                    .await
                    .map_err(|e| server::make_service_error(&e))?;
                let mut parts = Items::default();
                for part in result.contents {
                    parts.push(resources::content(part)?)?;
                }
                Ok(parts.finish())
            }
            Self::Resources | Self::Templates => self.list(&peer).await,
        }
    }

    async fn list(&self, peer: &Peer<RoleClient>) -> Result<String, ToolError> {
        let mut items = Items::default();
        let mut cursor = None;
        let mut seen = HashSet::new();
        for _ in 0..server::MAX_LIST_PAGES {
            let params = Some(PaginatedRequestParams::default().with_cursor(cursor));
            let next = match self {
                Self::Resources => {
                    let page = peer
                        .list_resources(params)
                        .await
                        .map_err(|e| server::make_service_error(&e))?;
                    for resource in page.resources {
                        items.push(resources::descriptor(resource)?)?;
                    }
                    page.next_cursor
                }
                Self::Templates => {
                    let page = peer
                        .list_resource_templates(params)
                        .await
                        .map_err(|e| server::make_service_error(&e))?;
                    for template in page.resource_templates {
                        items.push(resources::template(template))?;
                    }
                    page.next_cursor
                }
                _ => unreachable!(),
            };
            let Some(next) = next else {
                return Ok(items.finish());
            };
            if next.len() > runvil_plugin_sdk::sys::RV_MAX_TOOL_TEXT || !seen.insert(next.clone()) {
                return Err(failed("invalid or repeated MCP listing cursor"));
            }
            cursor = Some(next);
        }
        Err(failed("MCP listing exceeds 64 pages"))
    }
}

// Keep a bounded result as pages arrive. A failed page discards the whole
// answer, never a partial list that looks complete to a script.
#[derive(Default)]
struct Items {
    body: String,
    count: usize,
}

impl Items {
    fn push(&mut self, item: Value) -> Result<(), ToolError> {
        if self.count >= MAX_ITEMS {
            return Err(failed("MCP list exceeds 4096 entries"));
        }
        let item = item.to_string();
        if self.body.len() + item.len() + 2 > runvil_plugin_sdk::sys::RV_MAX_RESULT {
            return Err(failed("MCP result exceeds 16 MiB"));
        }
        self.body.push(if self.count == 0 { '[' } else { ',' });
        self.body.push_str(&item);
        self.count += 1;
        Ok(())
    }

    fn finish(mut self) -> String {
        if self.count == 0 {
            return "[]".to_owned();
        }
        self.body.push(']');
        self.body
    }
}

fn failed(message: &'static str) -> ToolError {
    ToolError::new(ToolErrorKind::Backend, message)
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
    let (namespace, operation) = Operation::parse(name, args)?;
    let identity = snapshot
        .targets
        .get(&namespace)
        .ok_or_else(|| invalid("unknown or unavailable MCP server"))?;
    let profile = snapshot.profiles.get(&namespace).ok_or_else(unavailable)?;
    if !operation.supported(&profile.capabilities) {
        return Err(invalid(
            "the selected MCP server does not advertise this capability",
        ));
    }
    let peer = access
        .peer(&namespace, identity, |ready| {
            ready
                .peer
                .peer_info()
                .is_some_and(|info| operation.supported(&Capabilities::from(&info.capabilities)))
        })
        .await?;
    let runtime = access.servers.runtime.as_ref().ok_or_else(unavailable)?;
    server::execute(runtime, operation.execute(peer)).await
}
