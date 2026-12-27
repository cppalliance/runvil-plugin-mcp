//! Prompt messages are data. The Lua author chooses which blocks to use
//! and whether any of them should be added to a model conversation.

use std::collections::HashMap;

use rmcp::model::{
    ArgumentInfo, CompleteRequestParams, CompletionContext, CompletionInfo, ContentBlock,
    GetPromptRequestParams, GetPromptResult, Prompt, Reference,
};
use runvil_plugin_sdk::ToolError;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{MAX_ITEMS, failed, invalid, record, resources};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Get {
    server: String,
    name: String,
    #[serde(default)]
    arguments: HashMap<String, String>,
}

pub(super) fn get_request(args: &str) -> Result<(String, GetPromptRequestParams), ToolError> {
    let request: Get = serde_json::from_str(args)
        .map_err(|_| invalid("expected server, name and optional string arguments"))?;
    if request.name.is_empty() {
        return Err(invalid("expected a prompt name"));
    }
    let mut params = GetPromptRequestParams::new(request.name);
    if !request.arguments.is_empty() {
        params = params.with_arguments(
            request
                .arguments
                .into_iter()
                .map(|(name, value)| (name, Value::String(value)))
                .collect(),
        );
    }
    Ok((request.server, params))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Complete {
    server: String,
    prompt: Option<String>,
    uri_template: Option<String>,
    argument: String,
    #[serde(default)]
    value: String,
    #[serde(default)]
    context: HashMap<String, String>,
}

pub(super) fn completion_request(args: &str) -> Result<(String, CompleteRequestParams), ToolError> {
    let request: Complete = serde_json::from_str(args).map_err(|_| {
        invalid(
            "expected server, prompt or uri_template, argument, optional value and string context",
        )
    })?;
    let reference = match (request.prompt, request.uri_template) {
        (Some(name), None) if name.is_empty() => return Err(invalid("expected a prompt name")),
        (None, Some(uri)) if uri.is_empty() => {
            return Err(invalid("expected a resource URI template"));
        }
        (Some(name), None) => Reference::for_prompt(name),
        (None, Some(uri)) => Reference::for_resource(uri),
        _ => return Err(invalid("specify exactly one of prompt or uri_template")),
    };
    if request.argument.is_empty() {
        return Err(invalid("expected an argument name"));
    }
    let mut params = CompleteRequestParams::new(
        reference,
        ArgumentInfo::new(request.argument, request.value),
    );
    if !request.context.is_empty() {
        params = params.with_context(CompletionContext::with_arguments(request.context));
    }
    Ok((request.server, params))
}

pub(super) fn descriptor(prompt: Prompt) -> Value {
    record(json!({
        "name":prompt.name,
        "title":prompt.title,
        "description":prompt.description,
        "arguments":prompt.arguments.unwrap_or_default(),
    }))
}

fn block(content: ContentBlock) -> Result<Value, ToolError> {
    Ok(match content {
        ContentBlock::Text(item) => json!({"type":"text","text":item.text}),
        ContentBlock::Image(item) => {
            json!({"type":"image","mime_type":item.mime_type,"data":item.data})
        }
        ContentBlock::Audio(item) => {
            json!({"type":"audio","mime_type":item.mime_type,"data":item.data})
        }
        ContentBlock::Resource(item) => {
            json!({"type":"resource","resource":resources::content(item.resource)?})
        }
        ContentBlock::ResourceLink(item) => {
            let mut link = resources::descriptor(item)?;
            link["type"] = json!("resource_link");
            link
        }
        _ => return Err(failed("unsupported MCP prompt content")),
    })
}

pub(super) fn messages(result: GetPromptResult) -> Result<String, ToolError> {
    if result.messages.len() > MAX_ITEMS {
        return Err(failed("MCP prompt exceeds 4096 messages"));
    }
    let mut messages = Vec::with_capacity(result.messages.len());
    for message in result.messages {
        messages.push(json!({"role":message.role,"content":block(message.content)?}));
    }
    encode(record(
        json!({"description":result.description,"messages":messages}),
    ))
}

pub(super) fn suggestions(result: CompletionInfo) -> Result<String, ToolError> {
    result
        .validate()
        .map_err(|_| failed("MCP completion exceeds 100 suggestions"))?;
    encode(record(json!({
        "values":result.values,
        "total":result.total,
        "has_more":result.has_more
    })))
}

fn encode(value: Value) -> Result<String, ToolError> {
    let text = value.to_string();
    if text.len() > runvil_plugin_sdk::sys::RV_MAX_RESULT {
        return Err(failed("MCP result exceeds 16 MiB"));
    }
    Ok(text)
}
