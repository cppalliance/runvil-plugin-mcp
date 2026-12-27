//! Script-only operations use normal, recorded tool calls. A native prelude
//! callback cannot yield, and the model must never be offered these helpers.

mod prompts;
mod resources;

use crate::catalog::{Access, RunCatalog, unavailable};
use crate::profile::Capabilities;
use crate::server;
use rmcp::model::{
    CompleteRequestParams, GetPromptRequestParams, PaginatedRequestParams,
    ReadResourceRequestParams,
};
use rmcp::service::{Peer, RoleClient};
use runvil_plugin_sdk::{ToolError, ToolErrorKind, ToolInfo};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashSet;

const INSTRUCTIONS: &str = "instructions";
const RESOURCES: &str = "resources";
const TEMPLATES: &str = "resource_templates";
const READ: &str = "read_resource";
const PROMPTS: &str = "prompts";
const GET_PROMPT: &str = "get_prompt";
const COMPLETE: &str = "complete";
const MAX_ITEMS: usize = 4096;

pub(super) fn is_helper(name: &str) -> bool {
    matches!(
        name,
        INSTRUCTIONS | RESOURCES | TEMPLATES | READ | PROMPTS | GET_PROMPT | COMPLETE
    )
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
    let strings = json!({"type":"object","additionalProperties":{"type":"string"}});
    let mut prompt = server.clone();
    prompt["properties"]["name"] = json!({"type":"string","minLength":1});
    prompt["properties"]["arguments"] = strings.clone();
    prompt["required"] = json!(["server", "name"]);
    let mut completion = server.clone();
    for name in ["prompt", "uri_template", "argument"] {
        completion["properties"][name] = json!({"type":"string","minLength":1});
    }
    completion["properties"]["value"] = json!({"type":"string"});
    completion["properties"]["context"] = strings;
    completion["required"] = json!(["server", "argument"]);
    completion["oneOf"] = json!([{"required":["prompt"]},{"required":["uri_template"]}]);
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
            server.clone(),
        )
        .with_structured_output(true),
        ToolInfo::new(READ, "Read all parts of one MCP resource in Lua.", read)
            .with_structured_output(true),
        ToolInfo::new(
            PROMPTS,
            "List MCP prompts and their arguments in Lua.",
            server,
        )
        .with_structured_output(true),
        ToolInfo::new(GET_PROMPT, "Retrieve an MCP prompt as data in Lua.", prompt)
            .with_structured_output(true),
        ToolInfo::new(
            COMPLETE,
            "Suggest an argument for a prompt or resource template in Lua.",
            completion,
        )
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
    Prompts,
    GetPrompt(GetPromptRequestParams),
    Complete(CompleteRequestParams),
}

impl Operation {
    fn parse(name: &str, args: &str) -> Result<(String, Self), ToolError> {
        match name {
            GET_PROMPT => {
                prompts::get_request(args).map(|(server, req)| (server, Self::GetPrompt(req)))
            }
            COMPLETE => {
                prompts::completion_request(args).map(|(server, req)| (server, Self::Complete(req)))
            }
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
                    PROMPTS => Self::Prompts,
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
            Self::Prompts | Self::GetPrompt(_) => caps.prompts,
            Self::Complete(_) => caps.completions,
        }
    }

    async fn execute(self, peer: Peer<RoleClient>, limit: usize) -> Result<String, ToolError> {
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
                let mut parts = Items::new(limit);
                for part in result.contents {
                    parts.push(resources::content(part)?)?;
                }
                Ok(parts.finish())
            }
            Self::GetPrompt(params) => {
                let answer = peer
                    .get_prompt(params)
                    .await
                    .map_err(|e| server::make_service_error(&e))?;
                prompts::messages(answer)
            }
            Self::Complete(params) => {
                let answer = peer
                    .complete(params)
                    .await
                    .map_err(|e| server::make_service_error(&e))?;
                prompts::suggestions(answer.completion)
            }
            Self::Resources | Self::Templates | Self::Prompts => self.list(&peer, limit).await,
        }
    }

    async fn list(&self, peer: &Peer<RoleClient>, limit: usize) -> Result<String, ToolError> {
        let mut items = Items::new(limit);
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
                Self::Prompts => {
                    let page = peer
                        .list_prompts(params)
                        .await
                        .map_err(|e| server::make_service_error(&e))?;
                    for prompt in page.prompts {
                        items.push(prompts::descriptor(prompt))?;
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
struct Items {
    body: String,
    count: usize,
    limit: usize,
}

impl Items {
    fn new(limit: usize) -> Self {
        Self {
            body: String::new(),
            count: 0,
            limit,
        }
    }

    fn push(&mut self, item: Value) -> Result<(), ToolError> {
        if self.count >= MAX_ITEMS {
            return Err(failed("MCP list exceeds 4096 entries"));
        }
        let item = item.to_string();
        if self.body.len() + item.len() + 2 > self.limit {
            return Err(crate::policy::oversized(self.limit));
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

// Optional fields should be nil in Lua. Omit only top-level absent fields.
fn record(mut object: Value) -> Value {
    if let Value::Object(fields) = &mut object {
        fields.retain(|_, value| !value.is_null());
    }
    object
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
    let dispatch = access
        .dispatch(&namespace, identity, |ready| {
            ready
                .peer
                .peer_info()
                .is_some_and(|info| operation.supported(&Capabilities::from(&info.capabilities)))
        })
        .await?;
    dispatch
        .execute(|peer, limit| operation.execute(peer, limit))
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_preserve_empty_answers_and_enforce_limits_at_the_boundary() {
        assert_eq!(Items::new(2).finish(), "[]");
        let mut items = Items::new(runvil_plugin_sdk::sys::RV_MAX_RESULT);
        for _ in 0..MAX_ITEMS {
            items.push(json!(0)).unwrap();
        }
        assert!(items.push(json!(0)).is_err());
        assert!(
            resources::descriptor(
                rmcp::model::Resource::new("docs://big", "big").with_size(u64::MAX)
            )
            .is_err()
        );
    }

    #[test]
    fn invalid_prompt_and_completion_arguments_fail_before_dispatch() {
        for (name, args) in [
            (GET_PROMPT, json!({"server":"docs","name":""})),
            (
                GET_PROMPT,
                json!({"server":"docs","name":"review","arguments":{"language":2}}),
            ),
            (
                COMPLETE,
                json!({"server":"docs","prompt":"","argument":"language"}),
            ),
            (
                COMPLETE,
                json!({"server":"docs","uri_template":"docs://{x}","argument":""}),
            ),
            (
                COMPLETE,
                json!({"server":"docs","prompt":"review","argument":"language","context":{"country":false}}),
            ),
        ] {
            let error = Operation::parse(name, &args.to_string()).err().unwrap();
            assert_eq!(error.kind(), ToolErrorKind::InvalidArguments);
        }
    }
}
