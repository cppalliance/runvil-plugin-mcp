---
name: Plugin API 0.16
overview: Add streaming output and optional permission requests to Runvil Plugins. Update Agent and Workshop, and test interactive approval with a sample application. Migrate Assistant separately after 0.16.
todos:
  - id: prove-callers
    content: Record what Agent and Workshop allow today. Test the proposed API with a file search and a call to a remote service.
    status: completed
  - id: abi-sdk
    content: Add the two operations to the Rust and C Plugin interfaces, examples and tests.
    status: completed
  - id: core
    content: Connect Plugins to the application running each tool. Test cancellation and replay.
    status: completed
  - id: plugins
    content: Have Plugins describe their own actions before executing them. Show progress during file searches.
    status: in_progress
  - id: hosts
    content: Update Agent and Workshop. Verify that both can show progress while skipping review and enforcing configured permissions.
    status: pending
  - id: rollout
    content: Rebuild the Runvil Plugins, Agent and Workshop against 0.16. Test the Workshop package and installers.
    status: pending
isProject: false
---

# Runvil Plugin API 0.16: asking permission and showing progress

## What happens when you run a prompt?

You run a Markdown prompt in Runvil Agent. You have given it read access to the Weather project's `src` folder. The prompt says:

> Find the word TODO in Rust files under src.

Agent starts the search immediately. It can show “32 files searched” while you wait. If Agent is busy, the count might jump from 32 to 96. Only the display skipped an update. The search still examines the same files and returns the same matches.

**Authorization** determines what a tool may do. If the prompt tries to read a private folder outside the allowed directories, the file access check refuses the read.

**Interactive approval** lets an application ask a person before a tool uses that access. Agent and Workshop skip this step. Runvil never builds the question or records an automatic “yes.” The same rule applies whether Lua or a model calls the tool.

## How an application can ask for approval

The **Host** is the application running the tool. The **Plugin** provides the tool. In this example, the Std Plugin provides the file search tool, Grep.

Today a Host that wants to ask permission must understand Grep's arguments well enough to explain the search. For example, it must know that `glob = "*.rs"` limits the search to Rust files. [Grep already interprets those arguments](runvil-plugin-std/crates/plugin-std/src/grep/args.rs) to run the search.

In 0.16, Grep describes the search using the values it will actually use. The Host decides whether to allow it. A small example in the Plugin API tests will enable review and show the question:

> Allow Grep to read and search the contents of files matching *.rs in Weather/src and its subfolders for the text “TODO”?

- **Deny:** Grep stops before listing any folders or reading any files.
- **Allow once:** Grep runs the search under the same file access restrictions as before.

The SDK's test Host supplies both decisions in automated tests. A Core integration test runs the same cases through the real Plugin loader.

## What a Plugin author writes

These are proposed Rust calls for 0.16. A Lua prompt author keeps using the existing tools.

**1. Describe the action if the application wants to review it.** Grep checks the search arguments first. It uses the same values to describe the search and to run it. For the example above, `directory` is `/project/src`, `pattern` is `TODO` and `file_filter` is `*.rs`.

```rust
call.request_permission(|| {
    PermissionRequest::new("files.search", directory)
        .detail("Text to find", pattern)
        .detail("Files to include", file_filter)
        .detail("Include subfolders", "Yes")
}).await?;
```

The `|| { ... }` part tells Runvil how to build the question. In an ordinary prompt the SDK skips that code and Grep proceeds to the usual file access checks. When the Host enables review, the SDK builds the question and waits for a decision. If the Host refuses, `?` returns a tool error before Grep starts reading.

The Plugin uses the same code in both modes. A successful return means the review step is complete or was skipped. It grants no additional access.

**2. Send output while working.** Grep already counts files and [pauses periodically during a search](runvil-plugin-std/crates/plugin-std/src/grep/find.rs). At that point it can report the current count:

```rust
call.emit(&format!("{searched} files searched\n"));
```

The Host takes the text or returns immediately. The Plugin keeps working either way. It returns the matches through the same `ToolOutput` it uses today. The application never has to reconstruct the answer from the updates.

## What an application author writes

In today's Rust API, an application gives a tool its identity, who called it and the file operations available to it:

```rust
let context = ToolContext::new(&tool_id, &origin, &files);
let result = pack.call(context, arguments).await?;
```

That code keeps its current behavior in 0.16: the application's configured permissions apply. A Pack is the group of tools the Plugin provides.

An application can add either feature independently. For example, Agent can display progress while running a prompt:

```rust
let setup = setup.tool_output(show_progress);
```

The example Host enables both approval and progress for one call:

```rust
let context = ToolContext::new(&tool_id, &origin, &files)
    .with_approval(&review)
    .with_output(&show_progress);
let result = pack.call(context, arguments).await?;
```

- `review` checks the application's rules. It can decide immediately or ask the user and wait. It returns `AllowOnce` or `Deny`.
- `show_progress` receives a piece of text for this call. An application that wants to display it later copies it and returns. If it cannot keep up, it simply returns.

## Rules to preserve

- **Skipping review is different from losing a reviewer.** The Host chooses the mode when it starts a call. Once review is enabled, only an affirmative decision lets that action proceed. An error, timeout or closed reply channel ends the wait without permission. The call cannot switch to unattended execution.
- **Approve the action shown.** The Host knows which Plugin and tool it called, which project is open and who made the request. It checks the action and target against that context. Display labels are for people. They cannot grant access. Show all details needed to decide, escape misleading characters and reject requests too large to show in full. Keep credentials private.
- **Keep access checks in force.** Approval permits one attempt. The application's file, network and offline restrictions still apply. If a remote destination changes while the user decides, refuse the old request. A timeout after sending a request can mean the server already acted. Never send it again automatically.
- **Match each answer to its question.** Two searches can run at once. One tool can also ask twice, for example to upload a draft and then to publish it. Give each question its own reply. Cancellation or expiry closes it, and a late reply cannot approve another action.
- **Keep progress separate from results.** Display updates as plain text beside the correct tool call. Only the final answer goes back to the model or Lua. Replaying a saved answer shows the recorded result without rerunning the tool, repeating progress or asking again. New work after replay uses current permissions.

## Implementation and tests

1. **Write tests for today's behavior first.** Record what Agent and Workshop allow and refuse. Start with Grep and a call through the MCP Plugin, which connects Runvil to external tools. Count actual file reads and remote requests so the tests can detect a change in access.
2. **Add the two operations to the Plugin API.** Update the [Rust developer interface](runvil-plugin-api/crates/runvil-plugin-sdk/src/tool.rs), [C interface definition](runvil-plugin-api/crates/runvil-plugin-sys/src/lib.rs), [code that advances a call](runvil-plugin-api/crates/runvil-plugin-sdk/src/entry/tool.rs), [test Host](runvil-plugin-api/crates/runvil-plugin-sdk/src/testing.rs) and examples. Compile both caller examples before settling the public names.
3. **Connect both ways of running tools.** Add independent, optional approval and output callbacks to [ToolContext](runvil-core/crates/runvil-plugin/src/context.rs) for direct calls and [RunSetup](runvil-core/crates-harness/harness-runner/src/harness.rs) for prompts. By default the Harness runs prompts under configured permissions and skips interactive review. [Runvil Core](runvil-core/crates-harness/harness-runner/src/effect_loop.rs) associates each callback with the call that triggered it. Only the Host can enable review.
4. **Build permission requests where the action is understood.** Update [Std](runvil-plugin-std/crates/plugin-std/src/pack.rs) for reads, directory listings and searches, [Bashkit](runvil-plugin-bashkit/crates/plugin-bashkit/src/shell.rs) for commands and [MCP](runvil-plugin-mcp/crates/plugin-mcp-client/src/catalog.rs) for remote tools. Include the effective command time limit or the actual server, tool and arguments as appropriate. Apply the same check to [MCP calls from Lua](runvil-plugin-mcp/crates/plugin-mcp-client/src/script/structured.rs). Checking an existing job must never submit it again.
5. **Update Agent and Workshop in parallel.** In [Agent](runvil-agent/crates/agent-host/src/runner.rs) and [Workshop](runvil-workshop/crates/workshop/tools/src/lib.rs), use existing progress displays and configured permissions. Leave interactive review off. Keep command-line results separate from progress.
6. **Verify both modes.** Run Grep from Lua and from a model. With review off, count zero calls to the question builder and approval callback, even when progress is on. Prove that a forbidden read and an offline remote call still fail. Enable review in tests, check the full question, and confirm that denial or a lost reviewer prevents the action and approval permits one execution. Test two simultaneous calls, two successive questions, cancellation, a late reply and a changed destination. Compare the final matches with every update displayed, some ignored and all ignored. Test replay and returning to live work.

## Notes for the C and Rust implementers

Runvil advances a tool call in short steps. A Plugin can already ask the Host to read a file, pause and receive the answer on the next step. Reuse that mechanism for permission decisions.

- Append independent optional callbacks `emit(ctx, text)` and `request_permission(ctx, json)` and a permission answer to `RvToolCallArgs`. A null permission callback on the first step means the Host selected configured permissions only. The SDK skips building and serializing the question and continues in the same step. Keep that choice fixed for the call. A null output callback means the Host ignores progress.
- Preserve earlier field positions and reserved fields. Use `RvStr` and the existing text and JSON bounds. When the Plugin requests review, distinguish an unanswered request from allow and deny. Accepting the question for review is not approval.
- In [the Plugin loader](runvil-core/crates-host/host-plugin-loader/src/call.rs), allow one outstanding file or permission request per call. Return `RV_PENDING` and resume only with the matching answer. Send output from the active step, including before `finish` on the last step. Only `wake` can run on another thread. Cancel a pending call exactly once.
- Run the same invalid-input, ordering, cancellation and late-answer tests against the test Host and real loader. Verify the existing final result, trust marking and Lua JSON decoding. Keep the current result format and resource mechanism. Terminal-specific fields stay in the tools that use them.

## Shipping 0.16

Runvil checks that an application and its compiled Plugins use exactly the same binary interface. Rebuild each application in this rollout with matching 0.16 Plugins.

**Runvil Assistant is a separate follow-up after 0.16.** Leave its code, dependencies and existing Plugin binaries together at their current versions. Its build, tests and approval interface are outside this rollout.

1. Set `RV_API_MINOR` to 16 and the two Plugin API crates to 0.16.0. Regenerate the header with `cargo xtask header`. Check C and C++ layouts, Rust 1.85 support and rejection of mismatched 0.15 binaries.
2. Update Core, Std, Bashkit, RAG and URLs in parallel, then Web against updated Core. Update Core's [independent test Plugin](runvil-core/crates-harness/harness-test-plugin/src/lib.rs), public API listings, Lean checks and design notes. Run `cargo xtask verify`.
3. [MCP's automated tests](runvil-plugin-mcp/.github/workflows/ci.yml) use Agent, and Agent depends on MCP. Test a temporary 0.16 Agent build with both the historical and new MCP code. Keep the test that records with one and replays with the other. Once the updated Agent is available, use its published revision in those tests.
4. Update the dependency revisions and lockfiles for Agent and Workshop. Follow [Runvil's single-workspace instructions](runvil/CONTRIBUTING.md#work-in-one-workspace-with-local-dependencies) for each participating repository because the all-workspace commands include the deferred application. Repeat each repository's checks with its recorded dependencies. Test built-in and separately loaded Plugins on Linux and Windows.
5. Test [Workshop's packaged build](runvil-workshop/.github/workflows/bundle.yml) with all three Plugin libraries. Update [the installer](runvil/Cargo.toml) to use the tested Workshop revision, version and Rust toolchain. Run the installer tests on each supported platform. Report Teachpad's indirect dependency on Core separately.