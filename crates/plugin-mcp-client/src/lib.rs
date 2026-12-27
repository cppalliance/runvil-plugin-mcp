//! Application-scoped MCP connections, Host permissions, and frozen run catalogs.

mod catalog;
mod entry;
mod plugin;
mod policy;
mod prelude;
mod profile;
mod script;
mod server;
mod structured;

pub use crate::plugin::Mcp;

#[cfg(feature = "export")]
runvil_plugin_sdk::export_plugin!(Mcp);

#[cfg(test)]
mod tests;
