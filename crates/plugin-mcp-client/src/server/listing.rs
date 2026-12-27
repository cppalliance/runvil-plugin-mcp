//! Paginated `tools/list` fetching, TTL tracking, and `ToolInfo` conversion.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rmcp::model::PaginatedRequestParams;
use rmcp::service::{Peer, RoleClient};
use runvil_plugin_sdk::ToolInfo;
use serde_json::Value;

use super::dispatch::service_cause;
use super::session::Session;
use super::{MAX_LIST_PAGES, Ready};
use crate::catalog::ListingBudget;

/// Preserve the server's original name and annotations until the run assigns an ID.
fn mcp_tool_info(namespace: &str, tool: rmcp::model::Tool) -> ToolInfo {
    let name = tool.name.into_owned();
    let annotations = tool.annotations;
    let title = tool.title.filter(|text| !text.is_empty()).or_else(|| {
        annotations
            .as_ref()
            .and_then(|a| a.title.clone())
            .filter(|text| !text.is_empty())
    });
    let description = tool
        .description
        .as_deref()
        .filter(|text| !text.is_empty())
        .or(title.as_deref())
        .unwrap_or(&name)
        .to_owned();
    let mut info = ToolInfo::new(
        name,
        description,
        Value::Object((*tool.input_schema).clone()),
    )
    .with_pack(namespace.to_owned());
    if let Some(title) = title {
        info = info.with_title(title);
    }
    if let Some(output_schema) = tool.output_schema {
        info = info.with_output_schema(Value::Object((*output_schema).clone()));
    }
    if let Some(annotations) = annotations {
        info = info
            .with_read_only_hint(annotations.read_only_hint)
            .with_destructive_hint(annotations.destructive_hint)
            .with_idempotent_hint(annotations.idempotent_hint)
            .with_open_world_hint(annotations.open_world_hint);
    }
    info
}

pub(super) async fn list_ready(
    namespace: &str,
    peer: &Peer<RoleClient>,
    session: Arc<Session>,
) -> Result<Ready, String> {
    let mut catalog = BTreeMap::new();
    let mut cursor = None;
    let mut seen = HashSet::new();
    let mut budget = ListingBudget::default();
    // A notification during pagination must also invalidate this generation.
    let mut generation = session.generation();
    let info = peer
        .peer_info()
        .ok_or("MCP server did not provide a protocol version")?;
    let modern = !info.protocol_version.has_initialize();
    // A documents or prompts server need not implement tools/list. Continue
    // probing older peers that report an entirely empty capabilities object.
    let caps = &info.capabilities;
    if caps.tools.is_none()
        && (caps.resources.is_some() || caps.prompts.is_some() || caps.completions.is_some())
    {
        return Ok(Ready::new(
            catalog,
            peer.clone(),
            session,
            generation,
            None,
            false,
        ));
    }
    let mut expires: Option<Instant> = None;
    let mut single_use = false;
    for _ in 0..MAX_LIST_PAGES {
        let result = peer
            .list_tools(Some(PaginatedRequestParams::default().with_cursor(cursor)))
            .await
            .map_err(|e| format!("listing MCP tools failed: {}", service_cause(&e)))?;
        let current = session.generation();
        if generation != current {
            // Restart within the same page and time budgets. A cursor from
            // before the change cannot describe the new catalog reliably.
            peer.clear_response_cache().await;
            generation = current;
            catalog.clear();
            seen.clear();
            budget = ListingBudget::default();
            expires = None;
            single_use = false;
            cursor = None;
            continue;
        }
        // A snapshot is only as fresh as its earliest expiring page. Older
        // servers predate cache hints and keep their connection lifetime.
        match result.ttl_ms {
            Some(0) => single_use = true,
            None => single_use |= modern,
            Some(ms) => {
                let expiry =
                    Instant::now() + Duration::from_millis(ms).min(Duration::from_hours(24));
                expires = Some(expires.map_or(expiry, |old| old.min(expiry)));
            }
        }
        for tool in result.tools {
            let info = mcp_tool_info(namespace, tool);
            budget.accept(&info)?;
            if catalog.insert(info.name.clone(), Arc::new(info)).is_some() {
                return Err("duplicate MCP tool".into());
            }
        }
        let Some(next) = result.next_cursor else {
            return Ok(Ready::new(
                catalog,
                peer.clone(),
                session,
                generation,
                expires,
                single_use,
            ));
        };
        if !seen.insert(next.clone()) {
            return Err("repeated MCP cursor".into());
        }
        cursor = Some(next);
    }
    Err("too many MCP tool pages".into())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn empty_title_and_description_fall_back_to_annotation_or_name() {
        let make = |value: Value| {
            let tool: rmcp::model::Tool = serde_json::from_value(value).unwrap();
            mcp_tool_info("demo", tool)
        };
        let named = make(json!({
            "name": "ping",
            "title": "",
            "inputSchema": {"type": "object"}
        }));
        assert_eq!(named.description, "ping");
        assert_eq!(named.title, None);

        let annotated = make(json!({
            "name": "ping",
            "title": "",
            "annotations": {"title": "Check health"},
            "inputSchema": {"type": "object"}
        }));
        assert_eq!(annotated.description, "Check health");
        assert_eq!(annotated.title.as_deref(), Some("Check health"));
        let mut budget = ListingBudget::default();
        assert!(budget.accept(&named).is_ok());
        let mut empty = named;
        empty.description.clear();
        assert!(budget.accept(&empty).is_err());
    }
}
