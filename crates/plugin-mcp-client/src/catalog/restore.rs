//! Persistent journal metadata serialization and backward-compatible catalog restoration.

use std::collections::{BTreeMap, BTreeSet};

use runvil_plugin_sdk::{Refusal, ToolInfo, sys};
use serde_json::{Map, Value, json};

use super::{
    Access, ListingBudget, MAX_RUN_BYTES, MAX_RUN_TOOLS, MAX_SERVERS, RunCatalog, invalid,
    local_name, valid_namespace,
};
use crate::profile::Profile;
use crate::script;
use crate::structured;

// Local tool IDs never contain '$'. Older journals hold only route rows.
#[cfg(test)]
pub(crate) const PROFILES: &str = "$servers.v1";
#[cfg(not(test))]
const PROFILES: &str = "$servers.v1";

// Bind script calls independently of tool routes, including for servers
// that publish only resources or prompts.
#[cfg(test)]
pub(crate) const TARGETS: &str = "$targets.v1";
#[cfg(not(test))]
const TARGETS: &str = "$targets.v1";

fn matches_helper_contract(actual: &ToolInfo, expected: &ToolInfo) -> bool {
    actual.name == expected.name
        && actual.pack.is_none()
        && actual.wire_name.is_none()
        && !actual.description.is_empty()
        && actual.description.len() <= sys::RV_MAX_TOOL_TEXT
        && actual
            .title
            .as_deref()
            .is_none_or(|t| t.len() <= sys::RV_MAX_TOOL_TEXT)
        && actual.input_schema == expected.input_schema
        && actual.output_schema == expected.output_schema
        && actual.read_only_hint == expected.read_only_hint
        && actual.destructive_hint == expected.destructive_hint
        && actual.idempotent_hint == expected.idempotent_hint
        && actual.open_world_hint == expected.open_world_hint
        && actual.structured_output == expected.structured_output
        && actual.survives_stop == expected.survives_stop
        && actual.observe_replay == expected.observe_replay
        && actual.describes_tools == expected.describes_tools
        && actual.model_only_call == expected.model_only_call
        && actual.changes_files == expected.changes_files
}

impl RunCatalog {
    // Remote tools take priority at the catalog limits. On restore, match
    // helpers by contract (ignoring prose changes) and keep the recorded info.
    pub(crate) fn add_helpers(&mut self, recorded: Option<Vec<ToolInfo>>) -> Result<(), Refusal> {
        let mut definitions = Vec::new();
        if !self.routes.is_empty() {
            definitions.push(structured::definition());
        }
        if !self.targets.is_empty() {
            definitions.extend(script::definitions());
            if !self.routes.is_empty() && self.profiles.values().any(Profile::tasks) {
                definitions.push(structured::task_definition());
            }
        }
        let mut remaining = match recorded {
            Some(tools) => {
                let mut map = BTreeMap::new();
                for tool in tools {
                    if map.insert(tool.name.clone(), tool).is_some() {
                        return Err(invalid());
                    }
                }
                Some(map)
            }
            None => None,
        };
        for definition in definitions {
            let chosen = match &mut remaining {
                Some(tools) => {
                    let Some(tool) = tools.remove(&definition.name) else {
                        continue;
                    };
                    if !matches_helper_contract(&tool, &definition) {
                        return Err(invalid());
                    }
                    tool
                }
                None => definition,
            };
            let size = serde_json::to_vec(&chosen).map_err(|_| invalid())?.len();
            if size > sys::RV_MAX_TOOL_JSON - 128 {
                return Err(invalid());
            }
            if self.routes.len() + self.helpers.len() < MAX_RUN_TOOLS
                && self.bytes + size <= MAX_RUN_BYTES
            {
                self.bytes += size;
                self.helpers.push(chosen);
            } else if remaining.is_some() {
                return Err(invalid());
            }
        }
        if remaining.is_some_and(|tools| !tools.is_empty()) {
            return Err(invalid());
        }
        Ok(())
    }

    pub(super) fn metadata(&self) -> Result<Value, Refusal> {
        let mut rows: Map<_, _> = self
            .routes
            .iter()
            .map(|(key, r)| (key.clone(), json!([r.namespace, r.name, r.identity])))
            .collect();
        if !self.profiles.is_empty() {
            rows.insert(PROFILES.into(), json!(self.profiles));
        }
        if !self.targets.is_empty() {
            rows.insert(TARGETS.into(), json!(self.targets));
        }
        let metadata = Value::Object(rows);
        if serde_json::to_vec(&metadata).map_err(|_| invalid())?.len() > MAX_RUN_BYTES {
            return Err(Refusal::new("MCP route metadata exceeds 8 MiB"));
        }
        Ok(metadata)
    }
}

impl Access {
    pub(crate) fn restore(
        &self,
        tools: Vec<ToolInfo>,
        metadata: &Value,
    ) -> Result<RunCatalog, Refusal> {
        let mut catalog = RunCatalog::default();
        let mut listings = BTreeMap::new();
        let profiles = metadata.get(PROFILES);
        if tools.len() > MAX_RUN_TOOLS {
            return Err(invalid());
        }
        if let Some(targets) = metadata.get(TARGETS) {
            let targets = targets.as_object().ok_or_else(invalid)?;
            if profiles.is_none() || targets.is_empty() || targets.len() > MAX_SERVERS {
                return Err(invalid());
            }
            let mut identities = BTreeSet::new();
            for (namespace, value) in targets {
                let identity = value.as_str().ok_or_else(invalid)?;
                self.validate_target(namespace, identity)?;
                if !identities.insert(identity) {
                    return Err(invalid());
                }
                catalog
                    .targets
                    .insert(namespace.clone(), identity.to_owned());
                listings.insert(namespace, (identity, ListingBudget::default()));
            }
        }
        let (helpers, tools): (Vec<_>, Vec<_>) = tools
            .into_iter()
            .partition(|t| structured::is_helper(&t.name) || script::is_helper(&t.name));
        if metadata.as_object().ok_or_else(invalid)?.len()
            != tools.len()
                + usize::from(profiles.is_some())
                + usize::from(!catalog.targets.is_empty())
        {
            return Err(invalid());
        }
        for mut tool in tools {
            let Some(
                [
                    Value::String(namespace),
                    Value::String(name),
                    Value::String(identity),
                ],
            ) = metadata[&tool.name].as_array().map(Vec::as_slice)
            else {
                return Err(invalid());
            };
            self.validate_target(namespace, identity)?;
            if (!catalog.targets.is_empty() && !catalog.targets.contains_key(namespace))
                || tool.survives_stop
                || tool.structured_output
                || tool.observe_replay
                || tool.describes_tools
                || tool.model_only_call
                || tool.changes_files
                || tool.wire_name.is_some()
                || tool.pack.is_some()
            {
                return Err(invalid());
            }
            let (expected, budget) = listings
                .entry(namespace)
                .or_insert_with(|| (identity.as_str(), ListingBudget::default()));
            if *expected != identity.as_str() {
                return Err(invalid());
            }
            // Measure the original listing before replacing long names with local IDs.
            let key = std::mem::replace(&mut tool.name, name.clone());
            tool.pack = Some(namespace.clone());
            budget.accept(&tool).map_err(|_| invalid())?;
            if key != local_name(namespace, name) {
                return Err(invalid());
            }
            catalog.insert(namespace, identity, tool)?;
        }
        if listings.len() > MAX_SERVERS {
            return Err(invalid());
        }
        if let Some(rows) = profiles {
            let rows = rows.as_object().ok_or_else(invalid)?;
            if rows.is_empty() || rows.len() != listings.len() {
                return Err(invalid());
            }
            for (namespace, (_, budget)) in listings {
                let row = rows.get(namespace).ok_or_else(invalid)?;
                let profile: Profile =
                    serde_json::from_value(row.clone()).map_err(|_| invalid())?;
                if !profile.valid(budget.count) {
                    return Err(invalid());
                }
                catalog.profiles.insert(namespace.clone(), profile);
            }
        }
        catalog.add_helpers(Some(helpers))?;
        Ok(catalog)
    }

    pub(crate) fn validate_target(&self, namespace: &str, identity: &str) -> Result<(), Refusal> {
        if !valid_namespace(namespace)
            || identity.len() != 64
            || !identity.bytes().all(|byte| byte.is_ascii_hexdigit())
            || (!self.inherit_offline && !self.allowed.contains(namespace))
        {
            return Err(invalid());
        }
        Ok(())
    }
}
