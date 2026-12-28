# Runvil MCP client

Use this Plugin as a linked dependency with default features disabled or build the exported dynamic library with `cargo build --release`. The Plugin and Host must both use API 0.16. Load exactly one MCP implementation per Plugin set.

Supply `runvil/mcp` inside `HostResources` on every Plugin call. Use `servers` for file-based configuration (which expands `${env:NAME}` and `${userHome}`, and defaults a stdio entry's `cwd` to the process working directory), or `resolvedServers` for already-resolved KeyStore entries (literal values, absolute executable paths, and an explicit absolute `cwd` for stdio entries).

Use `allowed` inside `runvil/mcp` to restrict discovery, render and dispatch without changing connection ownership: omit `allowed` to inherit all authorized servers, pass `["notes"]` to select namespaces, or pass `[]` to select none. Unknown or malformed entries fail closed. With `deferred` set to true, startup waits for live use so restoring a catalog stays offline.

One process-wide Plugin installation owns shared connections and retained catalogs. Initial server namespaces listed at load are pinned for the Plugin lifetime (empty load pins zero slots). Unowned connections stay warm for `CONNECTION_GRACE` (60 seconds), and unpinned dynamic catalogs stay retained for `CATALOG_GRACE` (180 seconds) independently of live transports, bounded by count and bytes during churn. TTL-only modern snapshots remain reusable across idle reconnects while uninvalidated, whereas servers supporting change notifications refresh after a disconnect gap.

Both HTTP and stdio connections try 2026-07-28 discovery first and fall back to legacy `initialize` automatically. A run freezes the permitted tools and routes. See [the authoring reference](docs/plugin-mcp.md).

By default the Host skips interactive review. A Host that enables review receives one `mcp.call` question before each new `tools/call` submission, including Lua structured calls and task starts. The target is the configured server namespace. The details give the original remote tool name and the complete JSON argument object, including defaults such as `{}`. Keep credentials in Host resources, outside tool arguments. Treat names and values as untrusted text and escape misleading characters for display.

Denial, a missing answer or an oversized question stops submission. Approval permits one attempt under the existing restrictions. The Plugin checks the route and credentials again after review. Polling and resuming an existing task only check its status. A timeout after submission can mean the server already acted. Check its state before retrying.

For job recovery in a new run, the Host can supply `taskDirectory` and a stable `taskScope` string inside `runvil/mcp`. Choose a dedicated absolute directory per trusted user, outside mounted workdirs. The Plugin keeps an encryption key and bounded, encrypted task receipts there. Scope, server, credentials and tool schema must match on resume. In Agent, set `RUNVIL_MCP_TASK_DIR` before launch. See [the Lua workflow](docs/plugin-mcp.md#pick-up-a-job-in-a-new-run).

The transport and result conversion code builds on the original Rust client in `runvil-core/crates/plugin-mcp` under the [Boost Software License](LICENSE).

## Verification

On pull requests and pushes to `master`, [CI](.github/workflows/ci.yml) runs formatting, strict Clippy, documentation checks, Rust tests and transport tests on Linux and Windows. The `ci-green` check succeeds when both platforms pass.

Run linked-mode Cargo checks before building the exported library, or give them a separate target directory. A build with the export feature disabled can replace the shared library that the Python suite loads.

The fixtures exercise 2024-11-05 over stdio, the March, June and November 2025 revisions over HTTP, and 2026-07-28 over both transports. The current checkout supplies the exported library. The linked client comes from the revision in the Agent build.

For an upgrade check, keep the sibling Agent binary as the baseline or set `RUNVIL_TEST_BASELINE_AGENT` to its path. Set `RUNVIL_TEST_LINKED_AGENT` to a second Agent executable built with this checkout linked in. CI builds the same pinned Agent revision twice, using [a Cargo patch](.github/linked-agent.toml) for the second build only. The suite runs live linked tests with that candidate and loads the shared library with the baseline. It compares the two manuals, records with the original bundled plugin, stops both servers, removes the configuration and replays offline with the candidate.

Run `cargo test --locked` for catalog, restore and configuration tests. Build this checkout and the sibling `runvil-agent` checkout with `cargo build --locked`. Run `python tests/transports.py -v` here to exercise the linked client and the exported library against local stdio and Streamable HTTP servers. The tests use a loopback model fixture to inspect static offers and dynamic discovery. They record real tool calls, stop the servers and replay without credentials. No external services are needed.

Set `RUNVIL_TEST_TASK_AGENT` to an Agent executable that passes the private storage configuration and links this Plugin. The transport suite then includes task recovery across process death, workspace isolation, expiry, and replay. The historical Agent used for the upgrade baseline predates this Host option.
