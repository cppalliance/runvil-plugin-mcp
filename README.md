# Runvil MCP client

Use this Plugin as a linked dependency with default features disabled or build the exported dynamic library with `cargo build --release`. The SDK lives in the sibling `runvil-plugin-api` checkout. Load exactly one MCP implementation per Plugin set.

Supply `mcpServers` in the application credentials at load for file-based configuration (which expands `${env:NAME}` and `${userHome}`), or `mcpResolvedServers` for already-resolved KeyStore entries (zero further expansion or `PATH` lookups). Attach with `{}` to inherit all servers or `{"servers":["notes"]}` to select namespaces. Both HTTP and stdio connections negotiate `2026-07-28` discovery first and fall back to legacy `initialize` automatically. A live process shares one connection per configured namespace. A run freezes the permitted tools and routes. See [the authoring reference](docs/plugin-mcp.md).

The transport and result conversion code builds on the original Rust client in `runvil-core/crates/plugin-mcp` under the [Boost Software License](LICENSE).

## Verification

Run `cargo test --locked` for catalog, restore and configuration tests. Build this checkout and the sibling `runvil-agent` checkout with `cargo build --locked`. Run `python tests/transports.py -v` here to exercise the linked client and the exported library against local stdio and Streamable HTTP servers. The tests use a loopback model fixture to inspect static offers and dynamic discovery. They record real tool calls, stop the servers and replay without credentials. No external services are needed.
