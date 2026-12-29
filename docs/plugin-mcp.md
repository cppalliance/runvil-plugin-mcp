# MCP servers

Declare `uses: [mcp]` in the prompt header to install the `mcp` userdata and wait for the selected servers. Use the exact server names from the application's configuration. A script can call a tool without offering it to the model.

## Choose what the model sees

```lua
tools.offer_dynamic("mcp")
mcp:offer("github", "get_issue")
mcp:offer("linear")
```

The selected tool and all Linear tools become static for this section. Other tools remain discoverable through `GetDynamicTools` and `CallDynamicTool`. Make all offers before the first round of `models.loop()`. Starting another section lets you choose again.

Call static tools directly. The Engine excludes them from discovery and refuses dynamic calls to them before contacting the server. When every offered tool is static, the Engine omits both discovery tools.

### Migrating from Core's legacy MCP client

Prompts using `mcp/get_dynamic_tools` or `mcp/call_dynamic_tool` need to change. For Lua, use `mcp:servers()` and `mcp:tools(server)` to list names, `mcp:describe(server, name)` to inspect a schema and `tools.call` with the handle from `mcp:tool(server, name)` to invoke it. For model access, use the offers above. The Engine's discovery tools take model-visible tool names rather than the old server and tool pair.

To limit discovery to a few tools, select them by their original names:

```lua
mcp:offer_dynamic("github", { "get_issue", "list_issues", "search_issues" })
mcp:offer("github", "get_issue")
```

The model sees `get_issue` each round and can discover the other two. Both methods accept a server alone, one tool name, or a nonempty list of names. Offering an available server with zero tools adds nothing. An unknown server or tool raises an error. The plugin checks every name before offering any of them. A static offer wins over a dynamic offer in either order.

## Find and call a tool from Lua

Use the server and tool names exactly as configured and published, including case and punctuation.

```lua
local issue = mcp:tool("github", "get_issue")
if issue == nil then return "Issue lookup unavailable" end
return tools.call(issue, { owner = "example", repo = "project", issue_number = 42 })
```

`mcp:tool(server, name)` returns a Runvil Tool like `tools.get`, or `nil` if the tool is unavailable. Inspect `issue.description` and `issue.parameters`, then pass the Tool to `tools.call`, `tools.offer` or `tools.offer_dynamic`. Looking it up does not offer it to the model.

`mcp:servers()` lists permitted servers ready for this run, including servers publishing only documents or prompts. `mcp:tools(server)` lists their original tool names, or an empty list for a server with no tools or an unavailable server. Both lists are sorted. All three lookups use the frozen catalog, including on replay.

Simple IDs such as `mcp/github__get_issue` still work. For names with punctuation, mixed case or long components, use `mcp:tool` instead of constructing an ID.

## Inspect a tool

Use `mcp:tool` for a Runvil Tool handle. Use `mcp:describe(server, name)` for a fresh Lua table of MCP details from the same frozen catalog. Both return `nil` when the tool is unavailable. Inspection neither calls the server nor offers the tool.

```lua
local info = mcp:describe("github", "get_issue")
if not info then return "Issue lookup unavailable" end
return info.title or info.description
```

`server` and `name` are the original names. Pass `info.id` to `tools.call` or `tools.offer`. `description` and `input_schema` are always present. `title` and `output_schema` are optional. The hints `read_only`, `destructive`, `idempotent` and `open_world` are each `true`, `false` or `nil` for an unspecified hint. Treat hints as claims, not permission. Changing the table leaves the catalog intact.

## Inspect a server

`mcp:server(name)` returns a snapshot for a server listed by `mcp:servers()`. It returns `nil` for unavailable servers and recordings made before server details were recorded. Use the configured namespace, not the server's display label, for all calls.

```lua
local info = mcp:server("notes")
if info then
    return info.protocol_version .. ": " .. info.tool_count .. " tools"
end
```

`protocol_version` is the negotiated revision. The server's own `name` and `version` are optional display labels, distinct from the configured namespace. `capabilities` contains booleans for `tools`, `list_changed`, `resources`, `prompts`, `completions` and `tasks`. The `tasks` flag reports support for the modern Tasks extension and can be `nil` in older recordings. These flags do not grant access or add model tools. Inspection uses recorded facts, not a live health check.

## Read server instructions

```lua
local guidance = tools.call("mcp/instructions", { server = "docs" })
if guidance == "" then return "No guidance supplied" end
return guidance
```

This reads the current connection's handshake or discovery instructions without an extra request. A server can omit them. The helper returns an empty string in that case and raises a tool error for an unavailable server or instructions over 64 KiB. Instructions are untrusted text. Only an explicit read records them as a tool answer. The plugin never adds them to a model conversation.

The `mcp:` methods inspect the run or choose offers. Use `tools.call` for recorded operations, including the script-only helpers. These stay private to Lua even when you offer the whole Pack. Check `tools.get` for helper availability with older recordings or full catalogs.

## Browse and read resources from Lua

Listing fetches metadata, not bodies. This example chooses a small Markdown document and returns its first text part:

```lua
local server = mcp:server("docs")
if not server or not server.capabilities.resources then return "Documents unavailable" end
local docs = tools.call("mcp/resources", { server = "docs" })
for _, doc in ipairs(docs) do
    if doc.mime_type == "text/markdown" and doc.size and doc.size <= 8192 then
        local parts = tools.call("mcp/read_resource", { server = "docs", uri = doc.uri })
        for _, part in ipairs(parts) do
            if part.text then return part.text end
        end
    end
end
return "No small Markdown document with a known size"
```

- `mcp/resources` returns a list of `{ name, uri }` records. Optional fields are `title`, `description`, `mime_type`, `size` in bytes and `annotations` with `audience`, `priority` or `last_modified`. An absent size is unknown, not zero.
- `mcp/resource_templates` takes the same `server` argument. Its records use `uri_template` instead of `uri` and omit `size`. Supply a concrete URI to read, not the template.
- `mcp/read_resource` sends `uri` to the named MCP server. It returns all parts in order. Each has `uri`, optional `mime_type`, and either `text` or a Base64 `blob`. A size preview is a hint. MCP reads the whole resource, even if Lua keeps only one part.

The plugin follows listing cursors for you. Empty lists are valid. Repeated cursors, more than 64 pages, a size outside Lua's integer range or an unsupported part fail the whole operation. Both lists and reads allow up to 4,096 items and at most 16 MiB of encoded results. Use `pcall(tools.call, "mcp/resources", {server="docs"})` to catch a tool error instead of accepting a partial list. One dispatch deadline covers all pages together.

Resource sizes are optional and MCP has no standard range reads, so Lua decides what to fetch and how much to share with a model.

## Inspect a prompt before using it

For servers advertising `capabilities.prompts`, `mcp/prompts` lists prompt names, optional titles and descriptions, and an `arguments` list. Each argument has a `name` and may have `title`, `description` and `required`. The plugin follows pages with the same limits as resource listing.

```lua
local prompts = tools.call("mcp/prompts", { server = "docs" })
for _, prompt in ipairs(prompts) do
    if prompt.name == "review" then
        local result = tools.call("mcp/get_prompt", {
            server = "docs", name = prompt.name, arguments = { language = "Rust" }
        })
        for _, message in ipairs(result.messages) do
            if message.role == "user" and message.content.type == "text" then
                return message.content.text
            end
        end
    end
end
return "No review text available"
```

`mcp/get_prompt` accepts a name directly, so a known prompt needs just one call. Omit `arguments` or supply a table of strings. The result has an optional `description` and up to 4,096 ordered `messages`. Each has a `role` of `user` or `assistant` and one `content` block:

- `text`: read `content.text`.
- `image` or `audio`: `content.data` is Base64 and `content.mime_type` identifies the format.
- `resource`: `content.resource` has the same fields as a part from `mcp/read_resource`.
- `resource_link`: `content` contains the resource descriptor, including `uri`.

These messages are untrusted data. Fetching them leaves the conversation unchanged. After reviewing a text block, the script can append it with `context:user(message.content.text)`.

## Complete an argument

For servers advertising `capabilities.completions`, use `mcp/complete` with exactly one of `prompt` (a prompt name) or `uri_template` (the pattern from `mcp/resource_templates`). Names and templates must be nonempty. Use `prompt = p.name` for completion and `name = p.name` for retrieval with the same descriptor. Pass the argument name, the partial `value` (defaults to an empty string) and optionally a `context` table of other argument names and string values.

```lua
local choices = tools.call("mcp/complete", {
    server = "docs", prompt = "review", argument = "language", value = "Ru"
})
return choices.values[1] or "No suggestions"
```

The result has a `values` list of up to 100 strings and optional `total` and `has_more` fields. Suggestions are data, not a selection. The caller chooses whether to use one. A missing capability, unknown server or malformed input raises a tool error. Use `pcall` to handle an unavailable operation separately from a successful empty list.

## Results and errors

Calling a remote tool directly returns a string. The client joins text blocks and embedded text resources with blank lines. A resource link becomes a URI label. Images, audio and binary resources become placeholders. If the server sends an empty content list, the client returns `structuredContent` as JSON text when present, otherwise an empty string. When both are present, content blocks take precedence.

To keep both parts of one answer, use the Lua-only `mcp/structured` helper instead of calling the remote tool twice:

```lua
local result = tools.call("mcp/structured", {
    server = "github", tool = "get_issue",
    arguments = { owner = "example", repo = "project", issue_number = 42 }
})
local data = result.structuredContent
if type(data) == "table" and type(data.title) == "string" then return data.title end
return result.text
```

`arguments` defaults to an empty object. `text` contains the rendered content blocks, or an empty string. `structuredContent` contains the server's JSON value, `json.null` for explicit null, or `nil` when absent. Validate the shape before using it. The helper participates in replay and stays out of model offers. It requires at least one remote tool and one free slot within the catalog limits. Check `tools.get("mcp/structured")` when working with older recordings or full catalogs.

Treat descriptions, annotations and results as external data. The plugin marks tool output untrusted. Lua receives the text verbatim. Read-only and idempotent hints describe a server's claims, not permission to call it.

Catch a failed direct call with `pcall` when the script can recover. Invalid parameters mean the caller should check `tool.parameters`. For an authorization challenge, check the server credentials and granted permissions. A server's `isError` result raises a tool error with the server's text; protocol errors use client-written messages.

## Wait for a long-running tool

Use the Lua-only `mcp/task` helper to accept either an immediate answer or a deferred task from a modern server. The server decides which to return. For example, if the configured `demo` server publishes `greet`:

```lua
local server = mcp:server("demo")
if not server or not server.capabilities.tasks or not tools.get("mcp/task") then
    return "Tasks unavailable"
end
local result = tools.call("mcp/task", { server = "demo", tool = "greet" })
return result.text
```

Pass `arguments` as with `mcp/structured`. The result has the same `text` and optional `structuredContent` fields. Ordinary calls and model offers keep their existing behavior. The helper opts in to `io.modelcontextprotocol/tasks` only for this operation. It submits once, polls `tasks/get` using the server's latest interval (minimum 100 ms, default 1 second), and holds one concurrency slot and one `callTimeout` budget throughout.

The task ID stays inside the live exchange. Replay uses the recorded answer rather than submitting or polling again. A stopped process cannot resume a pending task through this helper. Failed, cancelled or interactive tasks raise a tool error. On timeout or abandonment with a known active task, the client makes a best-effort `tasks/cancel` request. Cancellation is not a rollback. Check remote state before repeating a write.

## Pick up a job in a new run

For a job that may outlive Agent, set `RUNVIL_MCP_TASK_DIR` before starting Agent. Choose an absolute path to a dedicated private directory outside prompt directories and mounted workdirs. Agent can create the last directory under an existing parent. Use mode 0700 on Unix or a parent with a private inherited ACL on Windows. Keep the directory and its key together and private. Give each trusted user their own directory and Agent process. The remote server must retain jobs across connections.

First, submit once from Lua. Save the local reference printed by this run. An immediate answer has `text` and optional `structuredContent` instead.

```lua
if not tools.get("mcp/start_task") then return "Task storage unavailable" end
local job = tools.call("mcp/start_task", {server="remote", tool="greet"})
if job.reference then return job.reference end
return job.text
```

In a **new run**, pass the saved reference as text input. Use the same workspace (or standalone mode), directory, server, tool definition and credentials.

```lua
local answer = tools.call("mcp/resume_task", {reference=args.text})
return answer.text
```

Resuming checks current permissions and only polls `tasks/get`. Each operation uses its own concurrency slot and call timeout. After a polling timeout or interruption, use the same reference again. One process can poll a reference at a time. A terminal reply retires the reference, including when the answer fails validation. Record the answer for offline replay. Replay uses recorded results without opening the store or contacting the server.

Only the local reference reaches Lua and the journal. The Plugin encrypts the remote ID in the private directory. A receipt expires at the earlier of the server's initial lifetime and 24 hours from creation. Expired receipts are cleaned up on access and during later submissions. The directory holds up to 256 receipts. Losing the directory, its key or the reference can prevent recovery. If submission was interrupted before a reference was returned, check the server before submitting again. Starting another task can duplicate the work.

## Configure and select servers

In Runvil Agent, use `runvil auth` to manage MCP Servers. Set `RUNVIL_MCP_CONFIG` to use a JSON file instead of the KeyStore. For example:

```json
{
  "mcpServers": {
    "notes": {
      "url": "https://example.org/mcp",
      "headers": { "Authorization": "Bearer ${env:NOTES_TOKEN}" },
      "startupTimeout": 30,
      "callTimeout": 1200,
      "maxConcurrentCalls": 4,
      "queueCapacity": 8,
      "maxResultBytes": 1048576
    }
  }
}
```

Each entry uses either `url` for Streamable HTTP or `command` for stdio. Supply local arguments as an `args` array of strings, an optional working directory as `cwd`, and child environment variables as an `env` object of strings. The child starts with a cleared environment. On Windows specify an executable ending in .exe. HTTP redirects are disabled. Leave protocol headers, including `Mcp-Param-*`, to the client.

File entries expand `${env:NAME}` and `${userHome}` at load, and default a stdio entry's `cwd` to the process working directory. Embedding applications pass `runvil/mcp` inside `HostResources`, using `servers` for file entries or `resolvedServers` for already resolved entries with literal values and, for stdio entries, both an absolute executable path and an explicit absolute `cwd`. Use each name and destination only once. Restart a running Agent daemon after changing its server configuration.

In the workspace's `runvil.toml`, select the servers this workspace may use:

```toml
[mcp]
servers = ["notes"]
```

Omit the section to inherit all enabled servers. Use `servers = []` to select none. A model offer chooses among permitted tools; it cannot grant access to another server.

## Set execution limits per server

In `runvil auth`, open **MCP Servers**, expand **Execution limits** for the server, and save your changes. Leave fields blank for defaults. Restart a running daemon to load the saved settings. If your Agent predates these controls, use `RUNVIL_MCP_CONFIG` with the optional integers alongside `url` or `command` as shown above. Embedding Hosts can pass the same fields in `runvil/mcp.resolvedServers`. The workspace selects servers; the application controls their limits.

- `startupTimeout`: 1 to 86,400 seconds per startup attempt, catalog refresh or subscription setup. Default 120.
- `callTimeout`: 1 to 86,400 seconds per dispatched operation. Default 300. Queueing and connection recovery can add waiting time. The Host can stop a run earlier.
- `maxConcurrentCalls`: 1 to 65,535 active operations shared by all runs using the server, including Lua helpers. Omit it to keep the transport's own concurrency behavior.
- `queueCapacity`: 0 to 65,535 waiting calls. Requires `maxConcurrentCalls` and defaults to 0. The example admits four active calls and eight waiting calls. A thirteenth call fails as busy before dispatch.
- `maxResultBytes`: 1 to 16,777,216 bytes. Default 16 MiB. Counts UTF-8 text, including a remote tool's error text, or the encoded JSON result. Client diagnostics such as authorization challenges remain readable. This is a result limit, not a limit on network traffic. An oversized answer fails the call instead of returning truncated data. The server may already have completed the operation.

Queued calls check the current server and tool schema when a slot opens. If another run refreshed the catalog and the requested tool disappeared or changed its input schema, the queued call fails before dispatch. Start a new run to use the updated catalog.

Limits apply to live calls. Replay uses the recorded answers. A bad setting makes that server unavailable, with its reason reported if all selected servers fail.

## Startup, limits and replay

The first run selecting a server starts its connection. Later runs in the same application share that connection. Both transports try `server/discover` for 2026-07-28 and fall back to `initialize` for older servers. Supported handshake revisions are 2025-11-25, 2025-06-18, 2025-03-26 and 2024-11-05. For HTTP use Streamable HTTP rather than the earlier standalone SSE transport.

Each HTTP server has its own connection pool. If the server supports keep-alive, the client can reuse up to two idle connections for 30 seconds. This saves connection setup, even for stateless MCP requests. It does not change the rule against resubmitting a failed tool call.

By default each startup attempt has 2 minutes to negotiate and list tools. A required Pack waits for the first attempts. If some servers fail, the others remain usable. If all selected servers fail, preparation reports their reasons. An optional Pack takes only servers ready at snapshot time. Check `mcp:servers()` to see which servers are available.

- Application: up to 128 configured servers.
- Per server: up to 64 listing pages, 1,000 tools and 2 MiB of serialized tool definitions.
- Per run: up to 4,096 tools and 8 MiB of serialized tool definitions.

Each run freezes its tool names, schemas and routes. When a listing page's `ttlMs` expires, the next required run waits for a refreshed catalog. Concurrent requests for the same expired listing share the refresh. A zero lifetime allows the current snapshot and asks for a fresh listing on the next run. An optional Pack can use the last complete listing while a refresh starts.

One loaded Plugin owns shared connections and retained catalogs. Initial server namespaces listed at load are pinned for the Plugin lifetime (empty load pins zero slots). Unowned connections stay warm for 60 seconds (`CONNECTION_GRACE`), and unpinned dynamic catalogs stay retained for 180 seconds (`CATALOG_GRACE`), bounded by count and bytes during churn. TTL-only modern snapshots can be reused across idle reconnects while uninvalidated, whereas servers supporting change notifications refresh after a disconnect gap.

A `notifications/tools/list_changed` message also marks a listing stale. The client accepts direct notifications from older servers. It requests `subscriptions/listen` from modern servers advertising tool list changes before the initial listing check so acknowledgment does not trigger a redundant download. If the stream ends, the client reopens it on the same connection with delays starting at 1 second and doubling up to 1 minute. Reconnection and stream loss invalidate the cached listing so the next run picks up missed changes.

Modern HTTP opens a fresh subscription when a stream drops. Only older initialization-based HTTP connections use event IDs to resume a stream. An explicit cancellation, rejection or authorization challenge stops subscription retries, including after acknowledgment. Cache expiration still applies when notifications are unavailable. Older servers without cache hints or change notifications keep their listing until reconnection.

If a list changes during pagination, the client discards the partial list and starts again within the same page and time limits. A server that keeps changing can be unavailable for that run. Other ready servers remain usable.

Offline replay restores the frozen catalog and the recorded answers without contacting the servers. Hosts can set `deferred` inside `runvil/mcp` for a continuation to postpone connection startup until live work. A live call checks the server selection, destination, authorization epoch, tool name and input schema again. Start a new run if the tool changed.

When replaying after an upgrade, keep the same workspace permissions and plugin selection. Switching from Agent's bundled plugin to a separately loaded library can change the recorded workspace policy even when both provide `mcp`. If Agent reports `journal.policy_conflict`, restore the original selection.

## Connection failures

The default deadline is 5 minutes for a dispatched call. On timeout or cancellation the client stops waiting and requests cancellation when possible. Cancellation cannot undo work the server already completed.

If a legacy HTTP session expires, the current call fails. A subsequent call waits for the client to reconnect and check the replacement tool list. The client never resubmits the failed call. A lost response can leave the outcome unknown, so check the remote state before repeating a write.
