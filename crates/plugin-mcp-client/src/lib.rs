//! Application-scoped MCP connections, Host permissions, and frozen run catalogs.

mod cache;
mod catalog;
mod entry;
mod plugin;
mod policy;
mod prelude;
mod profile;
mod receipt;
mod script;
mod server;

pub use crate::plugin::Mcp;

#[cfg(feature = "export")]
runvil_plugin_sdk::export_plugin!(Mcp);

#[cfg(test)]
mod tests;
