"""Run against local debug builds. No external service or model inference required."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading
import time
import unittest


MODERN = "2026-07-28"
LEGACY = "2025-11-25"
TASKS = "io.modelcontextprotocol/tasks"
PRIVATE_TASK = "fixture-private-task-identifier"
SCRIPT_HELPERS = (
    "structured", "instructions", "resources", "resource_templates", "read_resource",
    "prompts", "get_prompt", "complete", "task",
)


def allows_tasks(request):
    meta = request.get("params", {}).get("_meta", {})
    caps = meta.get("io.modelcontextprotocol/clientCapabilities", {})
    return caps.get("extensions", {}).get(TASKS) == {}


class Tasks:
    def __init__(self):
        self.polls = 0
        self.mode = "complete"
        self.created_at = datetime.now(timezone.utc)

    @staticmethod
    def answer(text, transport):
        return {
            "resultType": "complete", "content": [{"type": "text", "text": text}],
            "structuredContent": {"transport": transport}, "_meta": {"private": PRIVATE_TASK},
        }

    def respond(self, request, transport):
        method = request["method"]
        now = datetime.now(timezone.utc)
        if method == "tools/call":
            self.mode = request["params"]["arguments"].get("mode", "complete")
            self.polls = 0
            self.created_at = now
            if self.mode == "immediate":
                return self.answer(f"hello from {transport}", transport)
            if self.mode == "expiring":
                # One second left at receipt. A fresh TTL from receipt would allow a poll.
                self.created_at -= timedelta(seconds=59)
        state = {
            "taskId": PRIVATE_TASK, "status": "working", "ttlMs": 60000, "pollIntervalMs": 100,
            "createdAt": self.created_at.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "lastUpdatedAt": now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        }
        if method == "tools/call":
            if self.mode.startswith("seed_"):
                state["status"] = self.mode.removeprefix("seed_")
            if self.mode == "timeout":
                state["pollIntervalMs"] = 5000
            return dict(state, resultType="task")
        if method == "tasks/cancel":
            return {"resultType": "complete"}
        self.polls += 1
        if self.mode == "failed":
            return dict(state, status="failed", error={"code": -32603, "message": PRIVATE_TASK})
        if self.mode == "cancelled":
            return dict(state, status="cancelled")
        if self.mode == "mismatch":
            return dict(state, taskId="different-task")
        if self.polls == 1:
            return dict(state, pollIntervalMs=150)
        text = PRIVATE_TASK if self.mode == "echo" else f"task via {transport}"
        return dict(state, status="completed", result=self.answer(text, transport))


def reply(request, transport, lifecycle="modern", tasks=None):
    if "id" not in request:
        return None
    method = request["method"]
    if method == "server/discover":
        if lifecycle == "legacy":
            return {
                "jsonrpc": "2.0",
                "id": request["id"],
                "error": {"code": -32601, "message": "Method not found"},
            }
        result = {
            "resultType": "complete",
            "supportedVersions": [MODERN],
            "capabilities": {"tools": {}, "resources": {}, "extensions": {TASKS: {}}},
            "_meta": {"io.modelcontextprotocol/serverInfo": {"name": transport, "version": "1"}},
            "instructions": "fixture-private-instructions",
            "ttlMs": 0,
            "cacheScope": "private",
        }
    elif method == "initialize":
        result = {
            # An older implementation selects its own supported revision.
            "protocolVersion": "2024-11-05" if transport == "stdio" else LEGACY,
            "capabilities": {"tools": {}},
            "serverInfo": {"name": transport, "version": "1"},
        }
    elif method == "tools/list":
        result = {"tools": [{
            "name": "greet",
            "title": "Say hello",
            "description": "Greet",
            "inputSchema": {"type": "object", "properties": {}},
            "outputSchema": {"type": "object", "properties": {"transport": {"type": "string"}}},
            "annotations": {"readOnlyHint": True, "destructiveHint": False,
                            "idempotentHint": True, "openWorldHint": False},
        }, {
            "name": "other",
            "description": "A second tool",
            "inputSchema": {"type": "object", "properties": {}},
        }]}
    elif method in ("tasks/get", "tasks/cancel") or (
        method == "tools/call" and allows_tasks(request) and request["params"]["name"] == "greet"
    ):
        result = tasks.respond(request, transport)
    elif method == "tools/call":
        assert request["params"]["name"] in ("greet", "other")
        result = {"content": [{"type": "text", "text": f"hello from {transport}"}]}
        if request["params"]["name"] == "greet":
            result["structuredContent"] = {"transport": transport, "arguments": request["params"]["arguments"]}
    elif method == "resources/list":
        if request.get("params", {}).get("cursor") == "docs-page-2":
            result = {"resources": [{
                "uri": "docs://intro", "name": "intro", "mimeType": "text/markdown",
                "size": 42, "annotations": {"priority": 0.5}, "_meta": {"private": True},
            }]}
        else:
            result = {"resources": [{
                "uri": "docs://big", "name": "big", "mimeType": "text/markdown",
            }], "nextCursor": "docs-page-2"}
    elif method == "resources/templates/list":
        result = {"resourceTemplates": [{
            "name": "chapters", "uriTemplate": "docs://{chapter}", "title": "Chapters",
            "description": "All chapters", "mimeType": "text/markdown",
        }]}
    elif method == "resources/read":
        uri = request["params"]["uri"]
        result = {"contents": [
            {"uri": uri, "mimeType": "image/png", "blob": "YWJj", "_meta": {"private": True}},
            {"uri": uri, "mimeType": "text/markdown", "text": f"Guide via {transport}"},
        ]}
    elif method == "prompts/list":
        if request.get("params", {}).get("cursor") == "review-page":
            result = {"prompts": [{
                "name": "review", "title": "Review", "description": "Review one change",
                "arguments": [{"name": "language", "required": True}], "_meta": {"private": True},
            }]}
        else:
            result = {"prompts": [{"name": "intro"}], "nextCursor": "review-page"}
    elif method == "prompts/get":
        language = request["params"].get("arguments", {}).get("language", "plain text")
        result = {"description": "Preview", "_meta": {"private": True}, "messages": [
            {"role": "user", "content": {
                "type": "text", "text": f"Review in {language}", "_meta": {"private": True},
            }},
            {"role": "assistant", "content": {"type": "image", "data": "YWJj", "mimeType": "image/png"}},
            {"role": "user", "content": {"type": "audio", "data": "YWJj", "mimeType": "audio/wav"}},
            {"role": "user", "content": {"type": "resource", "resource": {
                "uri": "docs://intro", "text": "Embedded", "_meta": {"private": True},
            }}},
            {"role": "user", "content": {
                "type": "resource_link", "name": "intro", "uri": "docs://intro",
            }},
        ]}
    elif method == "completion/complete":
        prefix = request["params"]["argument"]["value"]
        if prefix == "Ru":
            completion = {"values": ["Rust", "Ruby"], "total": 3, "hasMore": True}
        elif prefix == "oversize":
            completion = {"values": ["extra"] * 101}
        else:
            completion = {"values": []}
        result = {"completion": completion}
    else:
        result = {}
    if lifecycle == "modern":
        result.setdefault("resultType", "complete")
        if method in ("tools/list", "resources/list", "resources/templates/list", "resources/read", "prompts/list"):
            result.update(ttlMs=0, cacheScope="private")
    return {"jsonrpc": "2.0", "id": request["id"], "result": result}


def serve_stdio(lifecycle="modern"):
    assert "OPENAI_API_KEY" not in os.environ
    assert os.environ["TOKEN"] == "only-the-child"
    with open("starts.txt", "a", encoding="ascii") as log:
        log.write("start\n")
    tasks = Tasks()
    for line in sys.stdin:
        request = json.loads(line)
        with open("stdio-requests.jsonl", "a", encoding="ascii") as log:
            log.write(json.dumps(request) + "\n")
        response = reply(request, "stdio", lifecycle, tasks)
        if response:
            print(json.dumps(response), flush=True)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path == "/redirected":
            self.server.methods.append("followed redirect")
        if self.server.drop_subscription:
            self.server.methods.append("unexpected GET")
            self.send_error(503)
            return
        self.send_error(405)

    def respond_to_subscription(self, request):
        ack = {"jsonrpc": "2.0", "method": "notifications/subscriptions/acknowledged", "params": {
            "_meta": {"io.modelcontextprotocol/subscriptionId": request["id"]},
            "notifications": {"toolsListChanged": True},
        }}
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        # Even an event ID and a legacy resume hint must not convert a
        # modern listen stream into a GET loop when the first stream ends.
        self.wfile.write(f"id: obsolete\nretry: 60000\ndata: {json.dumps(ack)}\n\n".encode())
        self.wfile.flush()
        if self.server.methods.count("subscriptions/listen") > 1:
            self.server.resubscribed.set()
            self.server.stop.wait(timeout=8)

    def model_reply(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.rounds.append(body)
        index = len(self.server.rounds) - 1
        if index < len(self.server.model_calls):
            call_id, name, arguments = self.server.model_calls[index]
            output = {
                "type": "function_call", "id": f"f{index}", "call_id": call_id,
                "name": name, "arguments": json.dumps(arguments),
            }
        else:
            output = {
                "type": "message", "role": "assistant", "id": "answer",
                "content": [{"type": "output_text", "text": "finished"}],
            }
        response = {"type": "response.completed", "response": {
            "status": "completed", "error": None, "output": [output],
        }}
        data = f"data: {json.dumps(response)}\n\n".encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        if self.path == "/redirected":
            self.server.methods.append("followed redirect")
            self.send_error(403)
            return
        if self.path == "/v1/responses":
            return self.model_reply()
        if self.headers.get("Authorization") != "Bearer server-secret":
            self.send_error(403)
            return
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.methods.append(request["method"])
        if self.server.redirect_status:
            self.send_response(self.server.redirect_status)
            self.send_header("Location", "/redirected")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.server.requests.append(request)
        self.server.mcp_headers.append({
            k.lower(): v for k, v in self.headers.items() if k.lower().startswith("mcp-")
        })
        if self.server.drop_subscription:
            if request["method"] == "subscriptions/listen":
                return self.respond_to_subscription(request)
            if request["method"] == "tools/call":
                self.server.resubscribed.wait(timeout=5)
        if request["method"] == self.server.stall_once:
            self.server.stall_once = None
            self.server.stalled.set()
            self.server.stop.wait(timeout=8)
            return
        if request["method"] == "tasks/cancel":
            self.server.task_cancelled.set()
        if request["method"] == "tools/call" and self.server.tasks.mode in ("mismatch", "timeout", "seed_input_required"):
            self.server.task_cancelled.wait(timeout=0.5)
        if request["method"] == self.server.challenge_method:
            self.send_response(401)
            self.send_header("WWW-Authenticate", 'Bearer realm="fixture-private-realm"')
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        response = reply(request, "http", "legacy" if self.server.legacy_version else self.server.lifecycle,
                         self.server.tasks)
        if request["method"] in ("server/discover", "initialize") and "result" in response:
            if self.server.capabilities is not None:
                response["result"]["capabilities"] = self.server.capabilities
        if request["method"] == "resources/list" and self.server.repeat_cursor:
            response["result"]["nextCursor"] = "docs-page-2"
        if self.server.legacy_version:
            if request["method"] == "initialize":
                self.server.offered_versions.append(request["params"]["protocolVersion"])
                response["result"]["protocolVersion"] = self.server.legacy_version
            elif request["method"] == "tools/call":
                self.server.sessions.append(self.headers.get("Mcp-Session-Id"))
                self.server.calls.append(request["params"]["name"])
                if self.server.expire_session and self.server.sessions[-1] == "session-1":
                    self.send_error(404)
                    return
        data = json.dumps(response).encode() if response else b""
        self.send_response(200 if response else 202)
        if self.server.legacy_version and request["method"] == "initialize":
            self.send_header("Mcp-Session-Id", f"session-{len(self.server.offered_versions)}")
        if response:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class PersistentHandler(Handler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def setup(self):
        super().setup()
        self.server.connections.append(self.client_address)


@contextmanager
def http_server(lifecycle="modern", *, persistent=False):
    handler = PersistentHandler if persistent else Handler
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        server.connections = []
        server.lifecycle = lifecycle
        server.tasks = Tasks()
        server.task_cancelled = threading.Event()
        server.capabilities = None
        server.repeat_cursor = False
        server.methods = []
        server.requests = []
        server.mcp_headers = []
        server.challenge_method = None
        server.redirect_status = None
        server.stall_once = None
        server.stalled = threading.Event()
        server.drop_subscription = False
        server.resubscribed = threading.Event()
        server.stop = threading.Event()
        server.rounds = []
        server.model_calls = []
        server.legacy_version = None
        server.expire_session = False
        server.offered_versions = []
        server.sessions = []
        server.calls = []
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server
        finally:
            server.stop.set()
            server.shutdown()
            thread.join()


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_AGENT = ROOT.parent / "runvil-agent/target/debug" / ("runvil.exe" if os.name == "nt" else "runvil")
BASELINE_AGENT = Path(os.environ.get("RUNVIL_TEST_BASELINE_AGENT", DEFAULT_AGENT)).resolve()
LINKED_CANDIDATE = (Path(os.environ["RUNVIL_TEST_LINKED_AGENT"]).resolve()
                    if os.environ.get("RUNVIL_TEST_LINKED_AGENT") else None)
TASK_AGENT = (Path(os.environ["RUNVIL_TEST_TASK_AGENT"]).resolve()
              if os.environ.get("RUNVIL_TEST_TASK_AGENT") else None)
LIB = ROOT / "target/debug" / {
    "win32": "plugin_mcp_client.dll",
    "darwin": "libplugin_mcp_client.dylib",
}.get(sys.platform, "libplugin_mcp_client.so")

PROMPT = """---
runvil: 0
name: client
description: Exercise both transports
uses: [mcp]
---

## Run

```lua
tools.offer_dynamic("mcp")
mcp:offer("demo", "greet")
mcp:offer("remote")
return tools.call("mcp/demo__greet", {}) .. tools.call("mcp/remote__greet", {})
```
"""


class AgentFixture(unittest.TestCase):
    def invoke(self, *args, success=True, agent=None):
        # The baseline loads the exported library. Linked calls use the candidate.
        if agent is None:
            agent = BASELINE_AGENT if "--plugin" in args else LINKED_CANDIDATE or BASELINE_AGENT
        result = subprocess.run(
            [agent, *args, "--no-keyring", "--no-user-plugins", "--no-system-plugins"],
            cwd=self.root, env=self.env, capture_output=True, text=True, timeout=35,
        )
        output = result.stdout + result.stderr
        self.assertNotIn("server-secret", output)
        self.assertNotIn("only-the-child", output)
        self.assertNotIn(PRIVATE_TASK, output)
        self.assertEqual(result.returncode == 0, success, output)
        return output

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.workspace = self.root / "prompts"
        self.workspace.mkdir()
        (self.workspace / "client.md").write_text(PROMPT, encoding="utf8")
        self.config = self.root / "mcp.json"
        self.env = {k: v for k, v in os.environ.items() if k.upper() in {
            "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "PATH", "LOCALAPPDATA", "APPDATA", "COMSPEC",
        }}
        self.env.update(
            RUNVIL_MCP_CONFIG=str(self.config), OPENAI_API_KEY="fixture",
            RUNVIL_MODEL="openai/gpt-5", HOME=str(self.root), USERPROFILE=str(self.root),
        )

    def configure(self, server, lifecycle="modern", remote="remote", **policy):
        self.config.write_text(json.dumps({"mcpServers": {
            "demo": {
                "command": sys.executable, "args": ["-u", str(Path(__file__).resolve()), "--stdio", lifecycle],
                "cwd": str(self.root), "env": {"TOKEN": "only-the-child"},
            },
            remote: {
                "url": f"http://127.0.0.1:{server.server_port}/mcp",
                "headers": {"Authorization": "Bearer server-secret"},
                **policy,
            },
        }}), encoding="utf8")

    def script(self, source):
        prompt = PROMPT.split("tools.offer_dynamic")[0] + source + "\n```\n"
        (self.workspace / "client.md").write_text(prompt, encoding="utf8")


class Transports(AgentFixture):
    def check_protocol(self, requests, lifecycle):
        methods = [request["method"] for request in requests]
        if lifecycle == "legacy":
            self.assertEqual(methods[:3], [
                "server/discover", "initialize", "notifications/initialized",
            ])
            self.assertEqual(requests[1]["params"]["protocolVersion"], LEGACY)
        else:
            self.assertEqual(methods[0], "server/discover")
            self.assertNotIn("initialize", methods)
        self.assertEqual(methods.count("tools/list"), 1)
        self.assertEqual(methods.count("tools/call"), 1)
        for request in requests:
            self.assertFalse(allows_tasks(request))
            if "id" not in request:
                continue
            meta = request.get("params", {}).get("_meta", {})
            if lifecycle == "modern" or request["method"] == "server/discover":
                self.assertEqual(meta["io.modelcontextprotocol/protocolVersion"], MODERN)
                self.assertEqual(meta["io.modelcontextprotocol/clientInfo"]["name"], "Runvil")
                self.assertIsInstance(meta["io.modelcontextprotocol/clientCapabilities"], dict)
            else:
                self.assertNotIn("io.modelcontextprotocol/protocolVersion", meta)

    def exercise(self, *options, lifecycle="modern"):
        args = ["--workspace", "prompts", "--journal", "runs.db", *options]
        if options or LINKED_CANDIDATE:
            version = MODERN if lifecycle == "modern" else "2024-11-05"
            inspect = f"""local info = mcp:server("demo")
assert(info.name == "stdio" and info.version == "1" and info.tool_count == 2)
assert(info.protocol_version == "{version}" and info.capabilities.tools)
assert(info.capabilities.resources == {str(lifecycle == "modern").lower()})
assert(info.instructions == nil and info._meta == nil)
assert(tools.call("mcp/instructions", {{server="demo"}}) == "{'fixture-private-instructions' if lifecycle == 'modern' else ''}")
"""
            (self.workspace / "client.md").write_text(
                PROMPT.replace("tools.offer_dynamic", inspect + "tools.offer_dynamic"), encoding="utf8",
            )
        with http_server(lifecycle) as server:
            self.configure(server, lifecycle)
            text = self.invoke("client.md", *args)
            # Lua receives the server text verbatim. Trust is separate metadata.
            self.assertIn("hello from stdiohello from http", text.splitlines())
            lines = (self.root / "stdio-requests.jsonl").read_text(encoding="ascii").splitlines()
            self.check_protocol([json.loads(line) for line in lines], lifecycle)
            self.check_protocol(server.requests, lifecycle)
            if lifecycle == "modern":
                for request, headers in zip(server.requests, server.mcp_headers, strict=True):
                    self.assertEqual(headers["mcp-protocol-version"], MODERN)
                    self.assertEqual(headers["mcp-method"], request["method"])
                    self.assertNotIn("mcp-session-id", headers)
                    if request["method"] == "tools/call":
                        self.assertEqual(headers["mcp-name"], request["params"]["name"])
        self.config.write_text("unreadable as JSON", encoding="utf8")
        for flags in [[], ["--offline"]]:
            replay = self.invoke("replay", "1", *args, *flags)
            self.assertIn("hello from stdiohello from http", replay.splitlines())
        self.assertEqual((self.root / "starts.txt").read_text(), "start\n")
        (self.workspace / "runvil.toml").write_text("[mcp]\nservers = []\n", encoding="utf8")
        error = self.invoke("replay", "1", *args, "--offline", success=False)
        self.assertIn("permissions changed", error)

    def help_text(self, agent, *options):
        return subprocess.run(
            [agent, "doc", "mcp", *options],
            cwd=self.root, env=self.env, capture_output=True, text=True, timeout=15, check=True,
        ).stdout

    def example(self, contains):
        manual = self.help_text(BASELINE_AGENT, "--plugin", LIB, "--no-default-plugins")
        matches = [block.split("```")[0] for block in manual.split("```lua\n")[1:]
                   if contains in block.split("```")[0]]
        self.assertEqual(len(matches), 1, contains)
        return matches[0]

    def docs_only(self, server, capabilities, **policy):
        self.configure(server, remote="docs", **policy)
        server.capabilities = capabilities
        (self.workspace / "runvil.toml").write_text(
            '[mcp]\nservers = ["docs"]\n', encoding="utf8",
        )

    def test_documented_instructions_on_a_resource_only_server(self):
        self.script("""\
assert(#mcp:servers() == 1 and mcp:servers()[1] == "docs")
assert(mcp:server("docs").tool_count == 0 and #mcp:tools("docs") == 0)
assert(mcp:server("docs").capabilities.resources and not mcp:server("docs").capabilities.tools)
assert(mcp:server("docs").instructions == nil and tools.get("mcp/structured") == nil)
for _, server in ipairs(mcp:servers()) do
    mcp:offer(server)
    mcp:offer_dynamic(server)
end
assert(not pcall(function() mcp:offer("docs", "unknown") end))
assert(not pcall(function() mcp:offer("docs", {}) end))
assert(not pcall(function() mcp:offer_dynamic("missing") end))
assert(not pcall(tools.call, "mcp/instructions", {server="demo"}))
""" + self.example('"mcp/instructions"'))
        args = ["--workspace", "prompts", "--plugin", LIB, "--journal", "instructions.db"]
        with http_server() as server:
            self.docs_only(server, {"resources": {}})
            self.assertIn("fixture-private-instructions", self.invoke("client.md", *args))
            self.assertEqual(server.methods, ["server/discover"])
        self.config.unlink()
        self.assertIn("fixture-private-instructions", self.invoke("replay", "1", *args, "--offline"))

    def test_resource_example_selects_a_known_size_and_replays(self):
        self.script("""\
local templates = tools.call("mcp/resource_templates", {server="docs"})
assert(#templates == 1 and templates[1].uri_template == "docs://{chapter}")
assert(templates[1].mime_type == "text/markdown" and templates[1].size == nil)
""" + self.example('"mcp/resources"'))
        args = ["--workspace", "prompts", "--plugin", LIB, "--journal", "docs.db"]
        with http_server() as server:
            self.docs_only(server, {"resources": {}})
            self.assertIn("Guide via http", self.invoke("client.md", *args))
            self.assertEqual(server.methods, ["server/discover", "resources/templates/list",
                                              "resources/list", "resources/list", "resources/read"])
            self.assertEqual(server.requests[-1]["params"]["uri"], "docs://intro")
            self.assertEqual(server.mcp_headers[-1]["mcp-name"], "docs://intro")
        self.config.unlink()
        self.assertIn("Guide via http", self.invoke("replay", "1", *args, "--offline"))

    def test_stdio_resource_parts_keep_binary_and_omit_private_metadata(self):
        self.script("""\
local docs = tools.call("mcp/resources", { server = "demo" })
assert(#docs == 2 and docs[1].size == nil and docs[2].size == 42)
assert(docs[2]._meta == nil and docs[2].annotations.priority == 0.5)
local parts = tools.call("mcp/read_resource", {server = "demo", uri = docs[2].uri})
assert(#parts == 2 and parts[1].blob == "YWJj" and parts[1].mime_type == "image/png")
assert(parts[1]._meta == nil and parts[1].text == nil and parts[2].blob == nil)
assert(parts[2].uri == docs[2].uri and parts[2].mime_type == "text/markdown")
return parts[2].text
""")
        with http_server() as server:
            self.configure(server)
            answer = self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB)
            self.assertIn("Guide via stdio", answer)

    def test_resource_errors_do_not_return_partial_lists_or_send_unavailable_reads(self):
        self.script("""\
assert(not pcall(tools.call, "mcp/read_resource", {server="demo",uri="docs://intro"}))
assert(not pcall(tools.call, "mcp/read_resource", {server="docs",uri=""}))
return tools.call("mcp/resources", {server="docs"})
""")
        with http_server() as server:
            server.repeat_cursor = True
            self.docs_only(server, {"resources": {}})
            error = self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB, success=False)
            self.assertIn("repeated MCP listing cursor", error)
            self.assertEqual(server.methods, ["server/discover", "resources/list", "resources/list"])

    def test_prompt_and_completion_examples_from_help_replay_offline(self):
        complete = self.example('"mcp/complete"')
        review = self.example('"mcp/prompts"')
        self.script(f"""local function pick()
{complete}
end
assert(pick() == "Rust")
{review}""")
        args = ["--workspace", "prompts", "--plugin", LIB, "--journal", "prompts.db"]
        with http_server() as server:
            self.docs_only(server, {"prompts": {}, "completions": {}})
            self.assertIn("Review in Rust", self.invoke("client.md", *args))
            self.assertEqual(server.methods, ["server/discover", "completion/complete",
                                              "prompts/list", "prompts/list", "prompts/get"])
            self.assertEqual(server.requests[1]["params"]["ref"], {"type": "ref/prompt", "name": "review"})
            self.assertEqual(server.requests[-1]["params"]["arguments"], {"language": "Rust"})
            self.assertEqual(server.mcp_headers[-1]["mcp-name"], "review")
            self.assertEqual(server.rounds, [])
        self.config.unlink()
        self.assertIn("Review in Rust", self.invoke("replay", "1", *args, "--offline"))

    def test_prompt_only_legacy_server_and_mixed_messages(self):
        self.script("""\
assert(#mcp:tools("docs") == 0)
local prompts = tools.call("mcp/prompts", {server="docs"})
assert(#prompts == 2 and #prompts[1].arguments == 0)
local p = prompts[2]
assert(p.name == "review" and p.title == "Review" and p._meta == nil)
assert(p.arguments[1].name == "language" and p.arguments[1].required)
assert(not pcall(tools.call, "mcp/resources", {server="docs"}))
assert(not pcall(tools.call, "mcp/complete", {server="docs", prompt=p.name, argument="language"}))
assert(not pcall(tools.call, "mcp/get_prompt", {server="docs", name=p.name, arguments={language=1}}))
local result = tools.call("mcp/get_prompt", {server="docs", name=prompts[1].name})
local m = result.messages
assert(result._meta == nil and result.description == "Preview" and #m == 5)
assert(m[1].content._meta == nil and m[1].content.text == "Review in plain text")
assert(m[2].role == "assistant" and m[2].content.type == "image" and m[2].content.data == "YWJj")
assert(m[3].content.type == "audio" and m[3].content.mime_type == "audio/wav")
assert(m[4].content.resource._meta == nil and m[4].content.resource.text == "Embedded")
assert(m[5].content.type == "resource_link")
return m[5].content.uri
""")
        with http_server("legacy") as server:
            self.docs_only(server, {"prompts": {}})
            output = self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB)
            self.assertIn("docs://intro", output)
            self.assertEqual(server.methods[3:], ["prompts/list", "prompts/list", "prompts/get"])
            self.assertNotIn("arguments", server.requests[-1]["params"])

    def test_completion_references_context_and_validation(self):
        self.script("""\
local call = tools.call
local q = {server="docs", argument="language", value="Ru", prompt="review"}
local result = call("mcp/complete", q)
assert(#result.values == 2 and result.total == 3 and result.has_more == true)
q.uri_template = call("mcp/resource_templates", {server="docs"})[1].uri_template
assert(not pcall(call, "mcp/complete", q))
q.prompt = nil
q.argument = "chapter"
q.value = nil
q.context = {section="basics"}
local empty = call("mcp/complete", q)
assert(#empty.values == 0 and empty.total == nil and empty.has_more == nil)
q.value = "oversize"
assert(not pcall(call, "mcp/complete", q))
q.uri_template = nil
assert(not pcall(call, "mcp/complete", q))
return result.values[1]
""")
        with http_server() as server:
            self.docs_only(server, {"resources": {}, "prompts": {}, "completions": {}})
            self.assertIn("Rust", self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB))
            calls = [r["params"] for r in server.requests if r["method"] == "completion/complete"]
            self.assertEqual(len(calls), 3)
            self.assertEqual(calls[1]["ref"], {"type": "ref/resource", "uri": "docs://{chapter}"})
            self.assertEqual(calls[1]["argument"], {"name": "chapter", "value": ""})
            self.assertEqual(calls[1]["context"], {"arguments": {"section": "basics"}})

    def test_dynamic_help_comes_from_the_exported_plugin(self):
        with http_server() as server:
            self.configure(server)
            help_text = self.help_text(BASELINE_AGENT, "--plugin", LIB, "--no-default-plugins")
            self.assertEqual(server.methods, [])
            self.assertFalse((self.root / "starts.txt").exists())
        for topic in (
            "mcp:servers()", "mcp:server(name)", "mcp:tools(server)", "mcp:tool(server, name)",
            "mcp:describe(server, name)", "input_schema", "output_schema",
            *(f"mcp/{name}" for name in SCRIPT_HELPERS),
            "mcp:offer(", "mcp:offer_dynamic(", "mcp/structured", "structuredContent", "isError",
            "RUNVIL_MCP_CONFIG", "runvil/mcp", "resolvedServers", "runvil.toml", "deferred",
            MODERN, LEGACY, "2024-11-05", "2 minutes", "5 minutes", "8 MiB",
            "Offline replay", "cancellation", "authorization challenge",
            "startupTimeout", "callTimeout", "maxConcurrentCalls", "queueCapacity", "maxResultBytes",
        ):
            self.assertIn(topic, help_text)

    def test_server_startup_timeout_stops_a_stalled_listing(self):
        with http_server() as server:
            self.docs_only(server, {"tools": {}}, startupTimeout=1)
            server.stall_once = "tools/list"
            error = self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB, success=False)
            self.assertIn("did not finish starting within 1 second", error)
            self.assertEqual(server.methods, ["server/discover", "tools/list"])

    def test_sequential_http_calls_reuse_a_connection(self):
        self.script("""\
for i = 1, 12 do
    assert(tools.call("mcp/docs__greet") == "hello from http")
end
return "done"
""")
        with http_server(persistent=True) as server:
            self.docs_only(server, {"tools": {}})
            self.assertIn("done", self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB))
            self.assertEqual(server.methods, ["server/discover", "tools/list"] + ["tools/call"] * 12)
            self.assertEqual(len(server.connections), 1)

    def test_dropped_modern_stream_resubscribes_without_http_resume(self):
        self.script('return tools.call("mcp/docs__greet")')
        with http_server() as server:
            self.docs_only(server, {"tools": {"listChanged": True}})
            server.drop_subscription = True
            result = self.invoke("client.md", "--workspace", "prompts", "--plugin", LIB)
            self.assertIn("hello from http", result)
            self.assertTrue(server.resubscribed.is_set(), server.methods)
            self.assertNotIn("unexpected GET", server.methods)
            self.assertEqual(server.methods.count("server/discover"), 1)
            self.assertEqual(server.methods.count("tools/call"), 1)

    def test_call_timeout_releases_server_capacity_for_the_next_operation(self):
        self.script("""\
local ok, err = pcall(tools.call, "mcp/remote__greet")
assert(not ok)
return err.message .. " " .. tools.call("mcp/remote__other")
""")
        with http_server() as server:
            self.configure(server, callTimeout=1, maxConcurrentCalls=1)
            server.stall_once = "tools/call"
            answer = self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB)
            self.assertIn("did not finish within 1 second", answer)
            self.assertIn("hello from http", answer)
            calls = [r["params"]["name"] for r in server.requests if r["method"] == "tools/call"]
            self.assertEqual(calls, ["greet", "other"])

    def test_result_budget_stops_pagination_and_keeps_other_servers_independent(self):
        self.script("""\
assert(not pcall(tools.call, "mcp/resources", {server="remote"}))
assert(not pcall(tools.call, "mcp/structured", {server="remote",tool="greet"}))
assert(not pcall(tools.call, "mcp/remote__greet"))
return tools.call("mcp/demo__greet")
""")
        with http_server() as server:
            self.configure(server, maxResultBytes=8)
            answer = self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB)
            self.assertIn("hello from stdio", answer)
            self.assertEqual(server.methods.count("resources/list"), 1)
            self.assertEqual(server.methods.count("tools/call"), 2)

    def test_documented_task_example_uses_stdio_and_replays_offline(self):
        self.script(self.example('tools.call("mcp/task"'))
        args = ["--workspace", "prompts", "--journal", "tasks.db", "--plugin", LIB]
        with http_server() as server:
            self.configure(server)
            self.assertIn("task via stdio", self.invoke("client.md", *args))
            requests = [json.loads(line) for line in
                        (self.root / "stdio-requests.jsonl").read_text(encoding="ascii").splitlines()]
            self.assertEqual([r["method"] for r in requests], [
                "server/discover", "tools/list", "tools/call", "tasks/get", "tasks/get",
            ])
            self.assertTrue(all(allows_tasks(r) for r in requests[2:]))
            self.assertNotIn(PRIVATE_TASK.encode(), (self.root / "tasks.db").read_bytes())
        self.config.unlink()
        self.assertIn("task via stdio", self.invoke("replay", "1", *args, "--offline"))
        self.assertEqual((self.root / "starts.txt").read_text(), "start\n")

    def test_tasks_are_opt_in_on_each_http_request(self):
        self.script("""\
local deferred = tools.call("mcp/task", {server="remote",tool="greet",arguments={mode="complete"}})
assert(deferred.structuredContent.transport == "http" and deferred.text == "task via http")
local immediate = tools.call("mcp/task", {server="remote",tool="other"})
assert(immediate.text == "hello from http")
return tools.call("mcp/remote__greet")
""")
        with http_server() as server:
            self.configure(server)
            self.assertIn("hello from http", self.invoke("client.md", "--workspace", "prompts", "--plugin", LIB))
            self.assertEqual(server.methods, ["server/discover", "tools/list", "tools/call",
                                              "tasks/get", "tasks/get", "tools/call", "tools/call"])
            self.assertEqual([allows_tasks(r) for r in server.requests],
                             [False, False, True, True, True, True, False])
            for i in (3, 4):
                self.assertEqual(server.requests[i]["params"]["taskId"], PRIVATE_TASK)
                self.assertEqual(server.mcp_headers[i]["mcp-name"], PRIVATE_TASK)

    def test_tasks_require_compatible_server_and_script(self):
        self.script("""\
assert(not mcp:server("remote").capabilities.tasks)
assert(not pcall(tools.call, "mcp/task", {server="remote", tool="greet"}))
return "unsupported"
""")
        for capabilities in ({"tools": {}}, {"tools": {}, "extensions": {TASKS: {"revision": "unknown"}}}):
            with self.subTest(capabilities=capabilities), http_server() as server:
                server.capabilities = capabilities
                self.configure(server)
                self.assertIn("unsupported", self.invoke("client.md", "--workspace", "prompts", "--plugin", LIB))
                self.assertEqual(server.methods, ["server/discover", "tools/list"])

    def test_task_errors_do_not_resubmit_or_leak_handles(self):
        reasons = {
            "failed": "task failed", "cancelled": "task was cancelled",
            "echo": "private task identifier", "timeout": "within 1 second",
            "mismatch": "did not match", "seed_failed": "task failed",
            "seed_cancelled": "task was cancelled", "seed_input_required": "interactive input",
        }
        for mode, reason in reasons.items():
            with self.subTest(mode=mode), http_server() as server:
                self.configure(server, callTimeout=1, maxConcurrentCalls=1)
                self.script(f"""\
local ok, err = pcall(tools.call, "mcp/task", {{server="remote",tool="greet",arguments={{mode="{mode}"}}}})
assert(not ok)
return err.message .. " " .. tools.call("mcp/remote__other")
""")
                journal = f"{mode}.db"
                answer = self.invoke("client.md", "--workspace", "prompts", "--plugin", LIB,
                                     "--journal", journal)
                self.assertIn(reason, answer)
                self.assertNotIn(PRIVATE_TASK.encode(), (self.root / journal).read_bytes())
                self.assertIn("hello from http", answer)
                calls = [r["params"]["name"] for r in server.requests if r["method"] == "tools/call"]
                self.assertEqual(calls, ["greet", "other"])
                if mode.startswith("seed_"):
                    self.assertNotIn("tasks/get", server.methods)
                self.assertEqual(server.methods.count("tasks/cancel"),
                                 int(mode in ("timeout", "mismatch", "seed_input_required")))
                for r in server.requests:
                    if r["method"] == "tasks/cancel":
                        self.assertTrue(allows_tasks(r))
                        self.assertEqual(r["params"]["taskId"], PRIVATE_TASK)

    @unittest.skipUnless(LINKED_CANDIDATE, "set RUNVIL_TEST_LINKED_AGENT for the upgrade check")
    def test_linked_upgrade_preserves_recordings_and_matches_exported_help(self):
        self.assertFalse(BASELINE_AGENT.samefile(LINKED_CANDIDATE), "upgrade requires two Agent builds")
        self.assertEqual(
            self.help_text(LINKED_CANDIDATE, "--no-user-plugins", "--no-system-plugins"),
            self.help_text(BASELINE_AGENT, "--plugin", LIB, "--no-default-plugins"),
        )
        # An older linked plugin sees the original calls. The candidate can
        # inspect the restored routes, but must not invent new recorded tools.
        inspect = """\
if mcp.describe then
    local info = mcp:describe("demo", "greet")
    assert(info.name == "greet" and info.description == "Greet")
    if mcp:server("demo") == nil then
        assert(tools.get("mcp/instructions") == nil and tools.get("mcp/resources") == nil)
    end
end
"""
        (self.workspace / "client.md").write_text(
            PROMPT.replace("tools.offer_dynamic", inspect + "tools.offer_dynamic"), encoding="utf8",
        )
        args = ["--workspace", "prompts", "--journal", "upgrade.db"]
        with http_server() as server:
            self.configure(server)
            original = self.invoke("client.md", *args, agent=BASELINE_AGENT)
            self.assertIn("hello from stdiohello from http", original.splitlines())
        self.config.unlink()
        replay = self.invoke("replay", "1", *args, "--offline", agent=LINKED_CANDIDATE)
        self.assertIn("hello from stdiohello from http", replay.splitlines())
        self.assertEqual((self.root / "starts.txt").read_text(), "start\n")

    def test_linked(self):
        self.exercise(lifecycle="modern")

    def test_linked_legacy(self):
        self.exercise(lifecycle="legacy")

    def test_shared_library(self):
        self.exercise("--plugin", LIB, lifecycle="modern")

    def test_shared_library_legacy(self):
        self.exercise("--plugin", LIB, lifecycle="legacy")

    def test_lua_catalog_uses_original_names_and_replays_offline(self):
        prompt = PROMPT.split("tools.offer_dynamic")[0] + """\
local servers = mcp:servers()
assert(#servers == 1 and servers[1] == "Docs.Team")
assert(mcp:server("demo") == nil and mcp:server("Docs.Team").tool_count == 2)
local names = mcp:tools("Docs.Team")
assert(#names == 2 and names[1] == "greet" and names[2] == "other")
assert(#mcp:tools("demo") == 0 and mcp:tool("demo", "greet") == nil)
assert(mcp:tool("Docs.Team", "Greet") == nil)
local greet = mcp:tool("Docs.Team", "greet")
assert(greet.description == "Greet" and greet.parameters.type == "object")
assert(greet == tools.get(greet.id))
local info = mcp:describe("Docs.Team", "greet")
assert(info.name == "greet" and info.server == "Docs.Team" and info.id == greet.id)
assert(info.title == "Say hello" and info.description == greet.description)
assert(info.input_schema.type == "object" and info.output_schema.properties.transport.type == "string")
assert(info.read_only == true and info.destructive == false)
assert(info.idempotent == true and info.open_world == false)
info.input_schema.type = "changed"
assert(mcp:describe(info.server, info.name).input_schema.type == "object")
local other = mcp:describe("Docs.Team", "other")
assert(other.title == nil and other.read_only == nil and other.output_schema == nil)
assert(mcp:describe("demo", "greet") == nil and mcp:describe("Docs.Team", "Greet") == nil)
assert(not pcall(function() mcp:describe("Docs.Team") end))
tools.offer(greet)
return tools.call(info.id, {})
```
"""
        (self.workspace / "client.md").write_text(prompt, encoding="utf8")
        (self.workspace / "runvil.toml").write_text(
            '[mcp]\nservers = ["Docs.Team"]\n', encoding="utf8",
        )
        args = ["--workspace", "prompts", "--plugin", LIB, "--journal", "catalog.db"]
        with http_server() as server:
            self.configure(server, remote="Docs.Team")
            self.assertIn("hello from http", self.invoke("client.md", *args))
            self.assertEqual(server.methods.count("tools/list"), 1)
            self.assertEqual(server.methods.count("tools/call"), 1)
        self.config.unlink()
        (self.root / "starts.txt").unlink(missing_ok=True)
        self.assertIn("hello from http", self.invoke("replay", "1", *args, "--offline"))
        self.assertFalse((self.root / "starts.txt").exists())

    def test_model_sees_only_promoted_schemas_and_can_call_them(self):
        self.exercise_offers(PROMPT.split("return tools.call")[0] + 'mcp:offer("demo", "greet")\n',
                             list_all=True)

    def test_static_before_dynamic(self):
        self.exercise_offers(PROMPT.split("tools.offer_dynamic")[0] + """\
mcp:offer("demo", "greet")
mcp:offer("remote")
tools.offer_dynamic("mcp")
""", list_all=True)

    def test_all_static_omits_discovery(self):
        self.exercise_offers(PROMPT.split("return tools.call")[0] + 'mcp:offer("demo")\n',
                             all_static=True)

    def test_structured_result_is_one_recorded_call(self):
        prompt = PROMPT.split("tools.offer_dynamic")[0] + """\
local result = tools.call("mcp/structured", {
    server = "remote", tool = "greet", arguments = { language = "en" }
})
assert(result.text == "hello from http")
assert(result.structuredContent.transport == "http")
assert(result.structuredContent.arguments.language == "en")
local plain = tools.call("mcp/structured", { server = "demo", tool = "other" })
assert(plain.structuredContent == nil)
return result.text .. plain.text
```
"""
        (self.workspace / "client.md").write_text(prompt, encoding="utf8")
        args = ["--workspace", "prompts", "--plugin", LIB, "--journal", "structured.db"]
        with http_server() as server:
            self.configure(server)
            self.assertIn("hello from httphello from stdio", self.invoke("client.md", *args))
            self.assertEqual(server.methods.count("tools/call"), 1)
        self.config.unlink()
        replay = self.invoke("replay", "1", *args, "--offline")
        self.assertIn("hello from httphello from stdio", replay)
        self.assertEqual((self.root / "starts.txt").read_text(), "start\n")

    def test_whole_pack_discovery_excludes_script_helpers(self):
        self.exercise_offers(PROMPT.split("return tools.call")[0], "--plugin", LIB, list_all=True)

    def test_static_offer_excludes_script_helpers(self):
        offers = "".join(f'tools.offer("mcp/{name}")\n' for name in SCRIPT_HELPERS)
        self.exercise_offers(PROMPT.split("return tools.call")[0] + offers, "--plugin", LIB)

    def test_grouped_offers_resolve_every_name_before_promotion(self):
        prompt = PROMPT.split("tools.offer_dynamic")[0] + """\
mcp:offer_dynamic("demo")
assert(not pcall(function() mcp:offer("demo", {"other", "missing"}) end))
assert(not pcall(function() mcp:offer("demo", {"other", 42}) end))
mcp:offer("demo", "greet")
mcp:offer_dynamic("remote", {"greet"})
mcp:offer("remote", {"greet", "other"})
"""
        self.exercise_offers(prompt, "--plugin", LIB)

    def exercise_offers(self, preamble, *options, list_all=False, all_static=False):
        args = ["--workspace", "prompts", "--journal", "tools.db", *options]
        with http_server() as server:
            server.model_calls = [("direct", "mcp_remote__greet", {})]
            expected = ["mcp_demo__greet", "mcp_remote__greet", "mcp_remote__other"]
            if all_static:
                expected.append("mcp_demo__other")
            else:
                expected.extend(["GetDynamicTools", "CallDynamicTool"])
                if list_all:
                    server.model_calls.extend([
                        ("catalog", "GetDynamicTools", {}),
                        ("promoted", "CallDynamicTool", {"toolName": "mcp_remote__greet", "arguments": {}}),
                    ])
                server.model_calls.extend([
                    ("schema", "GetDynamicTools", {"toolName": "mcp_demo__other"}),
                    ("dispatch", "CallDynamicTool", {"toolName": "mcp_demo__other", "arguments": {}}),
                ])
            self.configure(server)
            self.env.update(OPENAI_BASE_URL=f"http://127.0.0.1:{server.server_port}/v1",
                            RUNVIL_MODEL="openai-responses/gpt-5.4-mini")
            prompt = preamble + """messages:user("Greet")
models.loop()
return messages[#messages].content
```
"""
            (self.workspace / "client.md").write_text(prompt, encoding="utf8")
            answer = self.invoke("client.md", *args)
            self.assertIn("finished", answer)
            self.assertEqual(len(server.rounds), len(server.model_calls) + 1)
            results = {}
            for (call_id, _, _), request in zip(server.model_calls, server.rounds[1:], strict=True):
                result, = [item["output"] for item in request["input"]
                           if item.get("type") == "function_call_output" and item["call_id"] == call_id]
                results[call_id] = result
            if list_all:
                listing = json.loads(results["catalog"])
                self.assertEqual([entry["tool"] for entry in listing], ["mcp_demo__other"])
                self.assertNotIn("inputSchema", listing[0])
                self.assertIn("not a dynamic tool", results["promoted"])
            if not all_static:
                schema = json.loads(results["schema"])
                self.assertEqual(schema["tool"], "mcp_demo__other")
                self.assertIn("A second tool", schema["description"])
                self.assertEqual(schema["inputSchema"], {"type": "object", "properties": {}})
                self.assertIn("hello from stdio", results["dispatch"])
            for request in server.rounds:
                names = [tool["name"] for tool in request["tools"]]
                self.assertCountEqual(names, expected)
            calls = [r["params"] for r in server.requests if r["method"] == "tools/call"]
            self.assertEqual([(c["name"], c["arguments"]) for c in calls], [("greet", {})])
            self.assertNotIn("fixture-private-instructions", json.dumps(server.rounds))
            self.assertIn("hello from http", results["direct"])
        self.config.write_text("no credentials", encoding="utf8")
        replay = self.invoke("replay", "1", *args, "--offline")
        self.assertIn("finished", replay)
        self.assertEqual((self.root / "starts.txt").read_text(), "start\n")

    def exercise_http_session(self, version, *, expire=False):
        with http_server() as server:
            server.legacy_version = version
            server.expire_session = expire
            self.configure(server)
            output = self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB,
                                 success=not expire)
            self.assertEqual(server.sessions, ["session-1"])
            self.assertEqual(server.offered_versions, [LEGACY])
            if version >= "2025-06-18":
                for method, headers in zip(server.methods, server.mcp_headers, strict=True):
                    if method in ("tools/list", "tools/call"):
                        self.assertEqual(headers["mcp-protocol-version"], version)
            if not expire:
                self.assertIn("hello from http", output)

    def test_older_http_server_selects_its_own_revision(self):
        self.exercise_http_session("2025-03-26")
        self.exercise_http_session("2025-06-18")

    def test_expired_session_does_not_repeat_a_call(self):
        self.exercise_http_session("2025-11-25", expire=True)

    def test_discovery_refuses_redirects(self):
        (self.workspace / "runvil.toml").write_text('[mcp]\nservers = ["remote"]\n', encoding="utf8")
        self.script('return tools.call("mcp/remote__greet")')
        for status in (301, 302, 303, 307, 308):
            with self.subTest(status=status), http_server() as server:
                self.configure(server)
                server.redirect_status = status
                self.invoke("--workspace", "prompts", "client.md", success=False)
                self.assertIn("server/discover", server.methods)
                self.assertNotIn("followed redirect", server.methods)

    def test_authorization_challenge_does_not_expose_the_realm(self):
        (self.workspace / "runvil.toml").write_text(
            '[mcp]\nservers = ["remote"]\n', encoding="utf8",
        )
        prompt = PROMPT.split("tools.offer_dynamic")[0] + 'return tools.call("mcp/remote__greet")\n```\n'
        (self.workspace / "client.md").write_text(prompt, encoding="utf8")
        for method in ("server/discover", "tools/list", "tools/call"):
            with self.subTest(method=method), http_server() as server:
                server.challenge_method = method
                self.configure(server, maxResultBytes=1)
                error = self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB, success=False)
                self.assertIn("credentials and granted permissions", error)
                self.assertNotIn("fixture-private-realm", error)
                self.assertEqual(server.methods.count(method), 1)

    def test_session_expiry_recovers_for_a_different_call(self):
        prompt = PROMPT.split("tools.offer_dynamic")[0] + """\
local ok = pcall(tools.call, "mcp/remote__greet", {})
assert(not ok)
return tools.call("mcp/remote__other")
```
"""
        (self.workspace / "client.md").write_text(prompt, encoding="utf8")
        with http_server() as server:
            server.legacy_version = "2025-11-25"
            server.expire_session = True
            self.configure(server)
            result = self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB)
            self.assertEqual(server.calls, ["greet", "other"])
            self.assertEqual(server.sessions, ["session-1", "session-2"])
            self.assertEqual(server.methods.count("tools/list"), 2)
            self.assertIn("hello from http", result)

    def test_host_selection(self):
        with http_server() as server:
            self.configure(server)
            (self.workspace / "runvil.toml").write_text(
                '[plugins]\nenable = ["mcp"]\n[mcp]\nservers = ["demo"]\n', encoding="utf8",
            )
            error = self.invoke("--workspace", "prompts", "client.md", success=False)
            self.assertIn("unknown or unavailable MCP namespace or tool", error)
            self.assertNotIn("tools/call", server.methods)

    def test_unselected_http_server_warms_without_allowing_calls(self):
        with http_server() as server:
            self.configure(server)
            (self.workspace / "runvil.toml").write_text(
                '[mcp]\nservers = ["demo"]\n', encoding="utf8",
            )
            prompt = PROMPT.split("tools.offer_dynamic")[0] + 'return tools.call("mcp/demo__greet")\n```\n'
            (self.workspace / "client.md").write_text(prompt, encoding="utf8")
            output = self.invoke("--workspace", "prompts", "client.md", "--plugin", LIB)
            self.assertIn("hello from stdio", output)
            # Load warms configured servers with zero owners, while allowed=["demo"]
            # prevents any prompt from calling the unselected server.
            self.assertNotIn("tools/call", server.methods)


@unittest.skipUnless(TASK_AGENT, "set RUNVIL_TEST_TASK_AGENT to the Agent with linked task storage")
class TaskRecovery(AgentFixture):
    def setUp(self):
        super().setUp()
        self.store = (self.root / "task-store").resolve()
        self.store.mkdir(mode=0o700)
        self.env["RUNVIL_MCP_TASK_DIR"] = str(self.store)
        self.policy = self.workspace / "runvil.toml"
        self.policy.write_text('[mcp]\nservers = ["remote"]\n', encoding="utf8")

    def client(self, source, *flags):
        self.script(source)
        output = self.invoke("client.md", "--workspace", self.workspace.name, *flags, agent=TASK_AGENT)
        self.assertNotIn("rotated-secret", output)
        self.check_private_files()
        return output

    def check_private_files(self):
        # Inspect journals, sidecars and the store while the task is still pending, too.
        for path in self.root.rglob("*"):
            self.assertNotIn(PRIVATE_TASK, path.name)
            if path.is_file() and PRIVATE_TASK.encode() in path.read_bytes():
                self.fail(f"private task identifier in {path.relative_to(self.root)}")

    def start(self, server, mode="complete", **policy):
        self.configure(server, **policy)
        output = self.client(f"""\
assert(tools.get("mcp/start_task") and tools.get("mcp/resume_task"))
local job = tools.call("mcp/start_task", {{server="remote",tool="greet",arguments={{mode="{mode}"}}}})
for key in pairs(job) do assert(key == "reference") end
assert(#job.reference == 32 and job.reference:match("^[0-9a-f]+$"))
return job.reference
""", "--journal", "start.db")
        self.assertEqual(server.methods, ["server/discover", "tools/list", "tools/call"])
        self.assertTrue(allows_tasks(server.requests[-1]))
        self.assertEqual(server.tasks.mode, mode)
        match = re.search(r"^[0-9a-f]{32}$", output, re.MULTILINE)
        self.assertIsNotNone(match, output)
        return match.group()

    def reject(self, reference, *flags):
        return self.client(f"""\
assert(tools.get("mcp/resume_task"))
local ok, err = pcall(tools.call, "mcp/resume_task", {{reference="{reference}"}})
assert(not ok)
return err.message
""", *flags)

    def check_discovery_only(self, server, offset=0):
        self.assertEqual(server.methods[offset:], ["server/discover", "tools/list"])
        self.assertNotIn(PRIVATE_TASK, json.dumps(server.requests[offset:] + server.mcp_headers[offset:]))

    def test_catalog_requires_opt_in_and_modern_tasks(self):
        for lifecycle, store, capabilities in (
            ("modern", False, None), ("modern", True, {"tools": {}}), ("legacy", True, None),
        ):
            with self.subTest(lifecycle=lifecycle, store=store), http_server(lifecycle) as server:
                self.configure(server)
                server.capabilities = capabilities
                if store:
                    self.env["RUNVIL_MCP_TASK_DIR"] = str(self.store)
                else:
                    self.env.pop("RUNVIL_MCP_TASK_DIR")
                self.client("""\
assert(tools.get("mcp/start_task") == nil and tools.get("mcp/resume_task") == nil)
assert((tools.get("mcp/task") ~= nil) == mcp:server("remote").capabilities.tasks)
return "checked"
""")
                self.assertNotIn("tools/call", server.methods)

    def test_poll_timeout_then_resume_in_new_process_and_replay_offline(self):
        with http_server() as server:
            reference = self.start(server, callTimeout=1)
            server.stall_once = "tasks/get"
            self.assertIn("within 1 second", self.reject(reference, "--journal", "timeout.db"))
            self.assertEqual(server.methods.count("tasks/get"), 1)
            self.assertNotIn("tasks/cancel", server.methods)

            resume = f"""\
local answer = tools.call("mcp/resume_task", {{reference="{reference}"}})
for key in pairs(answer) do assert(key == "text" or key == "structuredContent") end
for key in pairs(answer.structuredContent) do assert(key == "transport") end
assert(answer.structuredContent.transport == "http" and answer.text == "task via http")
return answer.text
"""
            journal = ("--journal", "answer.db")
            self.assertIn("task via http", self.client(resume, *journal).splitlines())
            self.assertEqual(server.methods.count("tasks/get"), 3)
            for request, headers in zip(server.requests, server.mcp_headers, strict=True):
                if request["method"] == "tasks/get":
                    self.assertTrue(allows_tasks(request))
                    self.assertEqual(request["params"]["taskId"], PRIVATE_TASK)
                    self.assertEqual(headers["mcp-name"], PRIVATE_TASK)

            count = len(server.methods)
            self.reject(reference)
            self.check_discovery_only(server, count)
            self.assertEqual(server.methods.count("tools/call"), 1)
            self.assertNotIn("tasks/cancel", server.methods)

            self.script(resume)
            self.store.rename(self.root / "retired-store")
            self.config.rename(self.root / "retired.json")
            del self.env["RUNVIL_MCP_TASK_DIR"], self.env["RUNVIL_MCP_CONFIG"]
            count = len(server.methods)
            replay = self.invoke("replay", "1", "--offline", "--workspace", "prompts", *journal,
                                 agent=TASK_AGENT)
            self.assertIn("task via http", replay.splitlines())
            self.assertEqual(len(server.methods), count)
            self.assertEqual(server.rounds, [])

    def test_expiry_counts_from_creation(self):
        with http_server() as server:
            reference = self.start(server, "expiring")
            time.sleep(1.1)
            self.reject(reference)
            self.check_discovery_only(server, 3)

    def test_process_death_releases_lease_without_resubmission(self):
        with http_server() as server:
            reference = self.start(server)
            source = 'return tools.call("mcp/resume_task", {reference=args.text}).text'
            self.script(source)
            server.stall_once = "tasks/get"
            cmd = [TASK_AGENT, "client.md", "--workspace", "prompts", "--input", reference,
                   "--no-keyring", "--no-user-plugins", "--no-system-plugins"]
            with subprocess.Popen(cmd, cwd=self.root, env=self.env,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE) as waiting:
                try:
                    self.assertTrue(server.stalled.wait(timeout=6))
                    # Windows denies even read access to the locked file until exit.
                    busy = self.invoke("client.md", "--workspace", "prompts", "--input", reference,
                                       agent=TASK_AGENT, success=False)
                    self.assertIn("already in use", busy)
                    self.assertEqual(server.methods.count("tasks/get"), 1)
                finally:
                    waiting.kill()
                    output, errors = waiting.communicate(timeout=5)
            self.assertNotIn(PRIVATE_TASK.encode(), output + errors)
            self.check_private_files()
            self.assertIn("task via http", self.client(source, "--input", reference).splitlines())
            self.assertEqual(server.methods.count("tools/call"), 1)
            self.assertEqual(server.methods.count("tasks/get"), 3)
            self.assertNotIn("tasks/cancel", server.methods)

    def test_other_workspace_with_same_server_cannot_resume(self):
        with http_server() as server:
            reference = self.start(server)
            self.workspace = self.root / "other"
            self.workspace.mkdir()
            (self.workspace / "runvil.toml").write_bytes(self.policy.read_bytes())
            self.reject(reference)
            self.check_discovery_only(server, 3)

    def test_workdir_cannot_mount_task_storage(self):
        with http_server() as server:
            self.configure(server)
            self.script('return "unused"')
            output = self.invoke("client.md", "--workspace", "prompts", "--workdir", str(self.root),
                                 success=False, agent=TASK_AGENT)
            self.assertIn("RUNVIL_MCP_TASK_DIR", output)
            self.assertNotIn("tools/call", server.methods)

    def test_changed_credentials_reject_before_polling(self):
        with http_server() as server:
            reference = self.start(server)
            self.configure(server, headers={"Authorization": "Bearer server-secret", "X-Account": "rotated-secret"})
            self.reject(reference)
            self.check_discovery_only(server, 3)

    def test_replacement_endpoint_never_receives_original_id(self):
        with http_server() as server, http_server() as replacement:
            reference = self.start(server)
            self.configure(replacement)
            self.reject(reference)
            self.assertEqual(len(server.methods), 3)
            self.check_discovery_only(replacement)

    def test_workspace_cannot_resume_an_unselected_server(self):
        with http_server() as server:
            reference = self.start(server)
            self.policy.write_text('[mcp]\nservers = ["demo"]\n', encoding="utf8")
            self.reject(reference)
            # Load warms configured servers with zero owners, while allowed=["demo"]
            # prevents the second process from polling tasks/get or calling tools.
            self.assertNotIn("tasks/get", server.methods[3:])
            self.assertNotIn("tools/call", server.methods[3:])
            lines = (self.root / "stdio-requests.jsonl").read_text(encoding="ascii").splitlines()
            methods = [json.loads(line)["method"] for line in lines]
            self.assertIn("server/discover", methods)
            self.assertIn("tools/list", methods)
            self.assertTrue(set(methods).issubset({"server/discover", "tools/list"}))

    def test_immediate_answer_needs_no_reference(self):
        with http_server() as server:
            self.configure(server)
            output = self.client("""\
local answer = tools.call("mcp/start_task", {server="remote",tool="greet",arguments={mode="immediate"}})
assert(answer.reference == nil and answer.taskId == nil and answer._meta == nil)
assert(answer.structuredContent.transport == "http")
return answer.text
""", "--journal", "immediate.db")
            self.assertIn("hello from http", output.splitlines())
            self.assertEqual(server.methods, ["server/discover", "tools/list", "tools/call"])
            self.assertTrue(allows_tasks(server.requests[-1]))

    def test_invalid_or_unknown_reference_never_reaches_server(self):
        for reference in ("not-a-reference", "0" * 32):
            with self.subTest(reference=reference), http_server() as server:
                self.configure(server)
                self.reject(reference)
                self.check_discovery_only(server)

    def test_resume_rejects_an_answer_echoing_the_private_id(self):
        with http_server() as server:
            reference = self.start(server, "echo")
            self.assertIn("private task identifier", self.reject(reference, "--journal", "echo.db"))
            self.assertEqual(server.methods.count("tasks/get"), 2)
            self.assertEqual(server.methods.count("tools/call"), 1)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--stdio"]:
        serve_stdio(sys.argv[2] if len(sys.argv) > 2 else "modern")
    else:
        unittest.main()
