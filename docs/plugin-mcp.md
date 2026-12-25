# MCP servers

Declare `uses: [mcp]` to wait for the permitted servers and install the `mcp` userdata. Server names are namespaces. Use exact names from the application's MCP configuration.

```lua
tools.offer_dynamic("mcp")
mcp:offer("github", "get_issue")
mcp:offer("linear")
```

The selected tool and all Linear tools become static for this section. Other tools remain discoverable. Select before the first model loop. Remote descriptions and results come from the configured servers. A new run sees a new snapshot.

For simple names the Lua tool ID is `mcp/github__get_issue`. Use the original names with `mcp:offer` even for long or unusual names. A failed connection never retries a dispatched call.
