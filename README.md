# Runvil MCP client

Use this Plugin as a linked dependency with default features disabled or build the exported dynamic library with `cargo build --release`. The SDK lives in the sibling `runvil-plugin-api` checkout. Load exactly one MCP implementation per Plugin set.

Supply `mcpServers` in the application credentials at load for file-based configuration (which expands `${env:NAME}` and `${userHome}`, and defaults a stdio entry's `cwd` to the process working directory), or `mcpResolvedServers` for already-resolved KeyStore entries (literal values, absolute executable paths, and an explicit absolute `cwd` for stdio entries).

Attach with `{}` to inherit all servers, `{"servers":["notes"]}` to select namespaces, or `{"servers":[]}` to select none. A server connects or launches when a Host that selects it begins a run. Later Hosts share that connection. With `mcpDeferred` set to true, startup waits for live use so restoring a catalog stays offline.

Both HTTP and stdio connections try 2026-07-28 discovery first and fall back to legacy `initialize` automatically. A run freezes the permitted tools and routes. See [the authoring reference](docs/plugin-mcp.md).

The transport and result conversion code builds on the original Rust client in `runvil-core/crates/plugin-mcp` under the [Boost Software License](LICENSE).

## Verification

Run linked-mode Cargo checks before building the exported library, or give them a separate target directory. A build with the export feature disabled can replace the shared library that the Python suite loads.

The fixtures exercise 2024-11-05 over stdio, the March, June and November 2025 revisions over HTTP, and 2026-07-28 over both transports. The current checkout supplies the exported library. The linked client comes from the revision in the Agent build.

For an upgrade check, keep the sibling Agent binary as the baseline and set `RUNVIL_TEST_LINKED_AGENT` to a second Agent executable built with this checkout linked in. The Python suite compares the candidate's embedded help with the exported library, records a run with the baseline, stops both servers, removes the configuration and replays offline with the candidate.

Run `cargo test --locked` for catalog, restore and configuration tests. Build this checkout and the sibling `runvil-agent` checkout with `cargo build --locked`. Run `python tests/transports.py -v` here to exercise the linked client and the exported library against local stdio and Streamable HTTP servers. The tests use a loopback model fixture to inspect static offers and dynamic discovery. They record real tool calls, stop the servers and replay without credentials. No external services are needed.
