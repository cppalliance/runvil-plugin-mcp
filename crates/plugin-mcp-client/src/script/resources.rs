//! Project the public MCP fields into Lua records. Resource URIs go back
//! to their originating server; the plugin never dereferences them locally.

use super::failed;
use rmcp::model::{Annotations, Resource, ResourceContents, ResourceTemplate};
use runvil_plugin_sdk::ToolError;
use serde_json::{Value, json};

pub(super) fn record(mut object: Value) -> Value {
    if let Value::Object(fields) = &mut object {
        fields.retain(|_, value| !value.is_null());
    }
    object
}

fn annotations(value: Annotations) -> Value {
    record(json!({
        "audience": value.audience,
        "priority": value.priority,
        "last_modified": value.last_modified,
    }))
}

pub(super) fn descriptor(resource: Resource) -> Result<Value, ToolError> {
    if resource.size.is_some_and(|n| n > i64::MAX as u64) {
        return Err(failed("MCP resource size exceeds the Lua integer range"));
    }
    Ok(record(json!({
        "uri": resource.uri,
        "name": resource.name,
        "title": resource.title,
        "description": resource.description,
        "mime_type": resource.mime_type,
        "size": resource.size,
        "annotations": resource.annotations.map(annotations),
    })))
}

pub(super) fn template(template: ResourceTemplate) -> Value {
    record(json!({
        "uri_template": template.uri_template,
        "name": template.name,
        "title": template.title,
        "description": template.description,
        "mime_type": template.mime_type,
        "annotations": template.annotations.map(annotations),
    }))
}

pub(super) fn content(part: ResourceContents) -> Result<Value, ToolError> {
    let value = match part {
        ResourceContents::TextResourceContents {
            uri,
            mime_type,
            text,
            ..
        } => {
            json!({"uri":uri,"mime_type":mime_type,"text":text})
        }
        ResourceContents::BlobResourceContents {
            uri,
            mime_type,
            blob,
            ..
        } => {
            json!({"uri":uri,"mime_type":mime_type,"blob":blob})
        }
        _ => return Err(failed("unsupported MCP resource content")),
    };
    Ok(record(value))
}
