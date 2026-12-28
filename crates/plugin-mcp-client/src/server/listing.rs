//! Paginated `tools/list` fetching, TTL tracking, `cacheScope`, and `ToolInfo` conversion.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use rmcp::model::{CacheScope, PaginatedRequestParams};
use rmcp::service::{Peer, RoleClient};
use runvil_plugin_sdk::ToolInfo;
use serde_json::Value;

use super::dispatch::service_cause;
use super::session::Session;
use super::{MAX_LIST_PAGES, Ready};
use crate::cache::{CatalogFreshness, Clock, RetainedCatalog};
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
    destination_id: &str,
    config_fp: [u8; 32],
    peer: &Peer<RoleClient>,
    session: Arc<Session>,
    clock: Arc<dyn Clock>,
) -> Result<(Ready, Option<RetainedCatalog>), String> {
    let mut catalog = BTreeMap::new();
    let mut approx_bytes = 0_usize;
    let mut cursor = None;
    let mut seen = HashSet::new();
    let mut budget = ListingBudget::default();
    // A notification during pagination must also invalidate this generation.
    let mut generation = session.generation();
    let info = peer
        .peer_info()
        .ok_or("MCP server did not provide a protocol version")?;
    let modern = !info.protocol_version.has_initialize();
    let list_changed_supported = info
        .capabilities
        .tools
        .as_ref()
        .and_then(|t| t.list_changed)
        == Some(true);
    // A documents or prompts server need not implement tools/list. Continue
    // probing older peers that report an entirely empty capabilities object.
    let caps = &info.capabilities;
    if caps.tools.is_none()
        && (caps.resources.is_some() || caps.prompts.is_some() || caps.completions.is_some())
    {
        let freshness = CatalogFreshness {
            expires_at: None,
            single_use: false,
            used: false,
            invalidated: false,
            saw_subscription_gap: false,
            is_legacy: !modern,
            list_changed_supported: false,
        };
        let retained = RetainedCatalog {
            destination_id: destination_id.to_owned(),
            config_fp,
            protocol_version: info.protocol_version.clone(),
            cache_scope: CacheScope::Private,
            tools: BTreeMap::new(),
            freshness: freshness.clone(),
            approx_bytes: 0,
        };
        return Ok((
            Ready::new(catalog, peer.clone(), session, generation, freshness, clock),
            Some(retained),
        ));
    }
    let mut expires: Option<Duration> = None;
    let mut single_use = false;
    let mut cache_scope = CacheScope::Public;
    for _ in 0..MAX_LIST_PAGES {
        let had_cursor = cursor.is_some();
        let result = peer
            .list_tools(Some(PaginatedRequestParams::default().with_cursor(cursor)))
            .await;
        let result = match result {
            Ok(res) => res,
            Err(e) => {
                if had_cursor {
                    // An invalid cursor requires clearing cached pages and
                    // restarting from the first page.
                    peer.clear_response_cache().await;
                }
                return Err(format!("listing MCP tools failed: {}", service_cause(&e)));
            }
        };
        let current = session.generation();
        if generation != current {
            // Restart within the same page and time budgets. A cursor from
            // before the change cannot describe the new catalog reliably.
            peer.clear_response_cache().await;
            generation = current;
            catalog.clear();
            approx_bytes = 0;
            seen.clear();
            budget = ListingBudget::default();
            expires = None;
            single_use = false;
            cache_scope = CacheScope::Public;
            cursor = None;
            continue;
        }
        // Treat mixed or absent scope conservatively as private.
        match result.cache_scope {
            Some(CacheScope::Public) if cache_scope == CacheScope::Public => {}
            _ => cache_scope = CacheScope::Private,
        }
        // A snapshot is only as fresh as its earliest expiring page. Preserve
        // the original receipt clock rather than resetting it on reuse.
        match result.ttl_ms {
            Some(0) => single_use = true,
            None => single_use |= modern,
            Some(ms) => {
                let page_now = clock.now();
                let expiry =
                    page_now + Duration::from_millis(ms).min(Duration::from_secs(24 * 60 * 60));
                expires = Some(expires.map_or(expiry, |old| old.min(expiry)));
            }
        }
        for tool in result.tools {
            let info = mcp_tool_info(namespace, tool);
            budget.accept(&info)?;
            approx_bytes += serde_json::to_vec(&info).map_or(0, |v| v.len());
            if catalog.insert(info.name.clone(), Arc::new(info)).is_some() {
                return Err("duplicate MCP tool".into());
            }
        }
        let Some(next) = result.next_cursor else {
            let effective_scope = if modern {
                cache_scope
            } else {
                CacheScope::Private
            };
            let freshness = CatalogFreshness {
                expires_at: if modern { expires } else { None },
                single_use,
                used: false,
                invalidated: false,
                saw_subscription_gap: false,
                is_legacy: !modern,
                list_changed_supported,
            };
            let retained = RetainedCatalog {
                destination_id: destination_id.to_owned(),
                config_fp,
                protocol_version: info.protocol_version.clone(),
                cache_scope: effective_scope,
                tools: catalog.clone(),
                freshness: freshness.clone(),
                approx_bytes,
            };
            return Ok((
                Ready::new(catalog, peer.clone(), session, generation, freshness, clock),
                Some(retained),
            ));
        };
        if !seen.insert(next.clone()) {
            peer.clear_response_cache().await;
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
        assert_eq!(
            make(json!({"name":"plain","inputSchema":{"type":"object"}})).description,
            "plain"
        );
        assert_eq!(
            make(json!({"name":"titled","title":"Display","inputSchema":{"type":"object"}}))
                .description,
            "Display"
        );
        assert_eq!(
            make(
                json!({"name":"ann","annotations":{"title":"Note"},"inputSchema":{"type":"object"}})
            )
            .description,
            "Note"
        );
    }
}
