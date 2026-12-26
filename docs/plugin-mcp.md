# MCP servers

Declare `uses: [mcp]` to wait for the permitted servers and install the `mcp` userdata. Server names are namespaces. Use exact names from the application's MCP configuration.

```lua
tools.offer_dynamic("mcp")
mcp:offer("github", "get_issue")
mcp:offer("linear")
```

The selected tool and all Linear tools become static for this section. Other tools remain discoverable. Select before the first model loop. Remote descriptions and results come from the configured servers. A new run sees a new snapshot.

To limit discovery to a few tools, select them by their original names:

```lua
mcp:offer_dynamic("github", { "get_issue", "list_issues", "search_issues" })
mcp:offer("github", "get_issue")
```

The model sees `get_issue` each round and can discover the other two. Both methods accept a server alone, one tool name, or a nonempty list of names. The plugin checks every name before offering any of them. A static offer wins over a dynamic offer in either order.

## Find and call a tool from Lua

Use the server and tool names exactly as configured and published, including case and punctuation.

```lua
local issue = mcp:tool("github", "get_issue")
if issue == nil then return "Issue lookup unavailable" end
return tools.call(issue, { owner = "example", repo = "project", issue_number = 42 })
```

`mcp:tool(server, name)` returns a Runvil Tool like `tools.get`, or `nil` if the tool is unavailable. Inspect `issue.description` and `issue.parameters`, call it directly, or pass it to `tools.offer` or `tools.offer_dynamic`. Looking it up does not offer it to the model.

`mcp:servers()` lists the permitted servers with at least one tool in this run. `mcp:tools(server)` lists their original tool names, or an empty list for an unavailable server. Both lists are sorted. All three lookups use the frozen catalog, including on replay.

Simple IDs such as `mcp/github__get_issue` still work.

## Connection failures

If a legacy HTTP session expires, the current call fails. The client reconnects and checks the new tool list for future calls. It never resubmits the failed call. A lost response can leave the outcome unknown, so check the remote state before repeating a write.
