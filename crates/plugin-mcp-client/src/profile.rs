//! Public facts that a Lua script may inspect and a journal may retain.
//! Do not serialize the peer, its instructions, raw metadata or connection settings.

use rmcp::model::{ProtocolVersion, ServerCapabilities, ServerPeerInfo};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Profile {
    protocol_version: ProtocolVersion,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    tool_count: usize,
    pub(super) capabilities: Capabilities,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Capabilities {
    tools: bool,
    list_changed: bool,
    pub(super) resources: bool,
    pub(super) prompts: bool,
    pub(super) completions: bool,
}

impl From<&ServerCapabilities> for Capabilities {
    fn from(caps: &ServerCapabilities) -> Self {
        Self {
            tools: caps.tools.is_some(),
            list_changed: caps.tools.as_ref().and_then(|t| t.list_changed) == Some(true),
            resources: caps.resources.is_some(),
            prompts: caps.prompts.is_some(),
            completions: caps.completions.is_some(),
        }
    }
}

fn label(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

impl Profile {
    pub(super) fn new(info: &ServerPeerInfo, tool_count: usize) -> Self {
        let implementation = info.server_info.as_ref();
        Self {
            protocol_version: info.protocol_version.clone(),
            name: implementation
                .map(|s| &s.name)
                .filter(|s| label(s))
                .cloned(),
            version: implementation
                .map(|s| &s.version)
                .filter(|s| label(s))
                .cloned(),
            tool_count,
            capabilities: Capabilities::from(&info.capabilities),
        }
    }

    pub(super) fn valid(&self, tools: usize) -> bool {
        self.tool_count == tools
            && ProtocolVersion::KNOWN_VERSIONS.contains(&self.protocol_version)
            && self.name.as_deref().is_none_or(label)
            && self.version.as_deref().is_none_or(label)
            && (!self.capabilities.list_changed || self.capabilities.tools)
    }
}
