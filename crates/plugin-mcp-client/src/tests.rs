use std::collections::BTreeSet;

use runvil_plugin_sdk::{Pack, Plugin, Preparation, ToolInfo};
use serde_json::{Value, json};

use crate::catalog::{
    Access, PROFILES, RunCatalog, TARGETS, local_name, unavailable, valid_namespace,
};
use crate::entry;
use crate::plugin::Mcp;
use crate::script;
use crate::server::{self, State};

fn catalog_for(plugin: &Mcp, settings: &str) -> Box<dyn Pack> {
    plugin
        .attach_with(settings)
        .unwrap()
        .unwrap()
        .begin_run()
        .unwrap()
        .new_pack("runvil/mcp")
        .unwrap()
}

fn tool() -> ToolInfo {
    ToolInfo::new("demo__greet", "Say hello", json!({"type":"object"}))
}

fn restore(tool: ToolInfo, original: &str) -> Preparation {
    Preparation::Restore {
        tools: vec![tool],
        metadata: json!({"demo__greet":["demo",original,"a".repeat(64)]}),
    }
}

#[test]
fn names_are_stable_disjoint_and_fit_the_wire_budget() {
    assert_eq!(local_name("demo", "get_issue"), "demo__get_issue");
    let inputs = [
        ("foo__bar", "baz"),
        ("foo", "bar__baz"),
        ("Foo", "Bar"),
        ("foo", "bar"),
        (
            "foo",
            "a very long and unusual tool name which would exceed sixty bytes",
        ),
        ("foo", "read/file"),
    ];
    let mut seen = BTreeSet::new();
    for (server, name) in inputs {
        let id = local_name(server, name);
        assert_eq!(id, local_name(server, name));
        assert!(id.len() + "mcp_".len() <= 64);
        assert!(seen.insert(id));
    }
}

#[test]
fn playback_preserves_explicit_empty_selection_and_rejects_tampered_routes() {
    let plugin = Mcp::load().unwrap();
    assert!(!plugin.has_thread());
    assert!(plugin.servers.runtime.is_none());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let attempt = |settings, request| {
        let pack = catalog_for(&plugin, settings);
        let result = runtime.block_on(pack.prepare(request).unwrap());
        assert_eq!(pack.tools().len(), usize::from(result.is_ok()));
        result.is_ok()
    };
    assert!(attempt("{}", restore(tool(), "greet")));
    assert!(attempt(r#"{"servers":["demo"]}"#, restore(tool(), "greet")));
    assert!(!attempt(r#"{"servers":[]}"#, restore(tool(), "greet")));
    assert!(!attempt(
        r#"{"servers":["other"]}"#,
        restore(tool(), "greet")
    ));
    assert!(!attempt("{}", restore(tool(), "write")));
    let mut forged = tool();
    forged.survives_stop = true;
    assert!(!attempt("{}", restore(forged, "greet")));
    assert!(!attempt(
        "{}",
        restore(tool().with_observe_replay(true), "greet")
    ));
    assert!(!attempt(
        "{}",
        restore(tool().with_wire_name("other"), "greet")
    ));
    assert!(!attempt(
        "{}",
        restore(tool().with_output_schema(json!(42)), "greet")
    ));
    let mut oversized = tool();
    oversized.description = "x".repeat(runvil_plugin_sdk::sys::RV_MAX_TOOL_TEXT + 1);
    assert!(!attempt("{}", restore(oversized, "greet")));
}

#[test]
fn server_profiles_preserve_old_recordings_and_match_recorded_routes() {
    let plugin = Mcp::load().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let restore = |metadata: Value| {
        let pack = catalog_for(&plugin, "{}");
        runtime.block_on(
            pack.prepare(Preparation::Restore {
                tools: vec![tool()],
                metadata,
            })
            .unwrap(),
        )
    };
    let mut rows = json!({"demo__greet":["demo","greet","a".repeat(64)]});
    assert_eq!(restore(rows.clone()).unwrap(), rows);
    rows[PROFILES] = json!({"demo":{
        "protocol_version":"2025-11-25", "tool_count":1,
        "capabilities":{"tools":true,"list_changed":false,"resources":false,
                        "prompts":false,"completions":false}
    }});
    assert_eq!(restore(rows.clone()).unwrap(), rows);
    for (field, value) in [
        ("tool_count", json!(2)),
        ("name", json!("bad\nname")),
        ("protocol_version", json!("unknown")),
        ("instructions", json!("private")),
    ] {
        let mut bad = rows.clone();
        bad[PROFILES]["demo"][field] = value;
        assert!(restore(bad).is_err());
    }
    rows[PROFILES]["other"] = rows[PROFILES]["demo"].clone();
    assert!(restore(rows).is_err());
}

#[test]
fn zero_tool_targets_are_bound_to_permissions_and_exact_script_helpers() {
    let plugin = Mcp::load().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let restore = |settings, metadata: Value, tools: Vec<ToolInfo>| {
        let pack = catalog_for(&plugin, settings);
        runtime.block_on(
            pack.prepare(Preparation::Restore { tools, metadata })
                .unwrap(),
        )
    };
    let rows = json!({
        (TARGETS):{"docs":"b".repeat(64)},
        (PROFILES):{"docs":{
            "protocol_version":"2026-07-28","tool_count":0,
            "capabilities":{"tools":false,"list_changed":false,"resources":true,
                            "prompts":false,"completions":false}
        }}
    });
    let mut sample = RunCatalog::default();
    sample.targets.insert("docs".into(), "b".repeat(64));
    let helpers = script::definitions(&sample);
    assert_eq!(restore("{}", rows.clone(), helpers.clone()).unwrap(), rows);
    assert!(restore(r#"{"servers":[]}"#, rows.clone(), helpers.clone()).is_err());
    let mut bad = rows.clone();
    bad[TARGETS]["docs"] = json!("bad");
    assert!(restore("{}", bad, helpers.clone()).is_err());
    let mut forged = helpers.clone();
    forged[0].wire_name = Some("advertised".into());
    assert!(restore("{}", rows.clone(), forged).is_err());
    let mut doubled = helpers.clone();
    doubled.push(helpers[0].clone());
    assert!(restore("{}", rows.clone(), doubled).is_err());
    // Reworded helper prose must not break replay; schema or flag changes must.
    let mut reworded = helpers.clone();
    reworded[0].description = "Older wording from a prior plugin release.".into();
    assert_eq!(restore("{}", rows.clone(), reworded.clone()).unwrap(), rows);
    let restored_pack = catalog_for(&plugin, "{}");
    runtime
        .block_on(
            restored_pack
                .prepare(Preparation::Restore {
                    tools: reworded.clone(),
                    metadata: rows.clone(),
                })
                .unwrap(),
        )
        .unwrap();
    assert_eq!(
        restored_pack
            .tools()
            .into_iter()
            .find(|t| t.name == reworded[0].name)
            .unwrap()
            .description,
        "Older wording from a prior plugin release."
    );
    let mut empty_desc = helpers.clone();
    empty_desc[0].description.clear();
    assert!(restore("{}", rows.clone(), empty_desc).is_err());
    let mut changed_schema = helpers.clone();
    changed_schema[0].input_schema = json!({"type":"object"});
    assert!(restore("{}", rows.clone(), changed_schema).is_err());
    let mut flipped_flag = helpers;
    flipped_flag[0].structured_output = true;
    assert!(restore("{}", rows, flipped_flag).is_err());
}

#[test]
fn settings_and_credentials_reject_malformed_types_and_duplicate_keys() {
    let plugin =
        Mcp::load_with(r#"{"mcpServers":{"demo":{"url":"https://example.test/mcp"}}}"#).unwrap();
    for bad in ["[]", "null", "true", "42", r#""demo""#] {
        assert!(
            plugin.attach_with(bad).is_err(),
            "expected refusal for {bad}"
        );
    }
    assert!(plugin.attach_with("{}").is_ok());
    assert!(plugin.attach_with(r#"{"servers":[]}"#).is_ok());

    for bad in [
        r#"{"mcpDeferred":"true"}"#,
        r#"{"mcpDeferred":null}"#,
        r#"{"mcpDeferred":1}"#,
        r#"{"mcpDeferred":false,"mcpDeferred":true}"#,
        r#"{"mcpServers":{},"mcpServers":{}}"#,
        r#"{"mcpResolvedServers":{},"mcpResolvedServers":{}}"#,
        r#"{"mcpServers":{"demo":{"url":"https://a.test"},"demo":{"url":"https://b.test"}}}"#,
        r#"{"mcpResolvedServers":{"demo":{"url":"https://a.test"},"demo":{"url":"https://b.test"}}}"#,
        r#"{"mcpServers":{"demo":{"url":"https://a.test","headers":{"Authorization":"a","Authorization":"b"}}}}"#,
    ] {
        assert!(Mcp::load_with(bad).is_err(), "expected refusal for {bad}");
    }
    // Unrelated plugin sections may contain keys MCP does not inspect.
    assert!(Mcp::load_with(r#"{"other":{"x":1,"x":2},"mcpDeferred":true}"#).is_ok());
}

#[test]
fn namespace_boundaries_match_between_load_and_restore() {
    let max = "a".repeat(256);
    let over = "a".repeat(257);
    assert!(valid_namespace(&max));
    assert!(!valid_namespace(&over));
    assert!(!valid_namespace(""));
    assert!(!valid_namespace("bad\nname"));
    let plugin = Mcp::load().unwrap();
    let access = Access {
        servers: plugin.servers.clone(),
        allowed: BTreeSet::new(),
        task_scope: None,
        inherit_offline: true,
    };
    let identity = "a".repeat(64);
    assert!(access.validate_target(&max, &identity).is_ok());
    for bad in ["", &over, "bad\nname"] {
        assert!(access.validate_target(bad, &identity).is_err());
        let config = json!({"mcpServers":{(bad):{"url":"https://example.test/mcp"}}});
        assert!(Mcp::load_with(&config.to_string()).is_err());
    }
}

#[test]
fn empty_tool_description_is_rejected_on_restore() {
    let mut empty = tool();
    empty.description.clear();
    let plugin = Mcp::load().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let pack = catalog_for(&plugin, "{}");
    assert!(
        runtime
            .block_on(pack.prepare(restore(empty, "greet")).unwrap())
            .is_err()
    );
}

#[test]
fn restoration_checks_server_identity_and_both_catalog_budgets() {
    let plugin = Mcp::load().unwrap();
    let access = Access {
        servers: plugin.servers.clone(),
        allowed: BTreeSet::new(),
        task_scope: None,
        inherit_offline: true,
    };
    let listing = |servers: usize, count: usize, text: usize| {
        let mut tools = Vec::new();
        let mut rows = serde_json::Map::new();
        for n in 0..servers {
            let namespace = format!("demo{n}");
            for i in 0..count {
                let name = format!("tool{i}");
                let local = local_name(&namespace, &name);
                rows.insert(local.clone(), json!([namespace, name, format!("{n:064x}")]));
                tools.push(ToolInfo::new(
                    local,
                    "x".repeat(text),
                    json!({"type":"object"}),
                ));
            }
        }
        (tools, Value::Object(rows))
    };
    let (tools, mut rows) = listing(1, 2, 1);
    assert!(access.restore(tools.clone(), &rows).is_ok());
    rows["demo0__tool1"][2] = json!("a".repeat(64));
    assert!(access.restore(tools, &rows).is_err());

    // Four listings fit in 8 MiB. A fifth fits alone but not in the same run.
    let (tools, rows) = listing(4, 31, 65_536);
    assert!(access.restore(tools, &rows).is_ok());
    for (servers, count, text) in [(1, 32, 65_536), (5, 31, 65_536), (1, 1001, 1), (129, 1, 1)] {
        let (tools, rows) = listing(servers, count, text);
        assert!(access.restore(tools, &rows).is_err(), "{servers} x {count}");
    }
}

#[test]
fn invalid_entry_is_isolated_and_an_extra_pack_does_not_wait_for_it() {
    let plugin = Mcp::load_with(r#"{"mcpServers":{"broken":{"url":"not-a-url"}}}"#).unwrap();
    assert!(plugin.attach_with(r#"{"servers":["missing"]}"#).is_err());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let required = catalog_for(&plugin, "{}");
    let refusal = runtime
        .block_on(required.prepare(Preparation::Required).unwrap())
        .unwrap_err();
    assert_eq!(
        refusal.reason(),
        "broken: MCP url must start with http:// or https://"
    );
    let extra = catalog_for(&plugin, "{}");
    assert_eq!(
        runtime
            .block_on(extra.prepare(Preparation::Extra).unwrap())
            .unwrap(),
        json!({})
    );
    assert!(extra.tools().is_empty());
}

#[test]
fn restoring_a_live_continuation_does_not_start_the_server() {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let config = json!({"mcpDeferred":true,"mcpServers":{"demo":{"url":url}}});
    let plugin = Mcp::load_with(&config.to_string()).unwrap();
    let pack = catalog_for(&plugin, "{}");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime
        .block_on(pack.prepare(restore(tool(), "greet")).unwrap())
        .unwrap();
    assert!(matches!(
        *plugin.servers.connections["demo"].state.borrow(),
        State::Starting
    ));
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn later_hosts_can_start_previously_unselected_servers() {
    use tokio::{
        net::TcpListener,
        time::{Duration, timeout},
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let config = json!({"mcpResolvedServers":{"demo":{"url":url}}});
    let plugin = Mcp::load_with(&config.to_string()).unwrap();
    assert!(plugin.attach_with(r#"{"servers":["unknown"]}"#).is_err());
    let default_host = plugin.attach_host().unwrap().unwrap();
    let _empty = catalog_for(&plugin, r#"{"servers":[]}"#);
    assert!(
        timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err()
    );
    let _selected = catalog_for(&plugin, r#"{"servers":["demo"]}"#);
    let _active = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let _all = default_host.begin_run().unwrap();
    assert!(
        timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err()
    );
}

#[test]
fn a_destination_has_one_credential_identity() {
    let config = json!({"mcpServers":{
        "first":{"url":"https://example.test:443","headers":{"Authorization":"one"}},
        "other":{"url":"https://example.test/","headers":{"Authorization":"two"}}
    }});
    assert!(Mcp::load_with(&config.to_string()).is_err());
    for name in ["first", "other"] {
        let mixed = json!({
            "mcpServers":{"first":{"url":"https://example.test:443"}},
            "mcpResolvedServers":{(name):{"url":"https://example.test/"}}
        });
        let error = Mcp::load_with(&mixed.to_string()).err().unwrap();
        assert_eq!(
            error.reason(),
            if name == "first" {
                "duplicate MCP namespace"
            } else {
                "configure each MCP destination only once"
            }
        );
    }
}

// One client request per loopback connection, as the test replies with Connection: close.
async fn reply_once(listener: &tokio::net::TcpListener, method: &str, result: Value) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    let (socket, _) = listener.accept().await.unwrap();
    let mut socket = BufReader::new(socket);
    let mut length = None;
    loop {
        let mut line = String::new();
        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = Some(value.trim().parse::<usize>().unwrap());
        }
    }
    let mut body = vec![0; length.unwrap()];
    socket.read_exact(&mut body).await.unwrap();
    let request: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(request["method"], method);
    let response = json!({"jsonrpc":"2.0", "id":request["id"], "result":result}).to_string();
    let http = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
        response.len()
    );
    socket.write_all(http.as_bytes()).await.unwrap();
}

#[tokio::test]
async fn expired_pages_refresh_once_for_concurrent_runs_without_mutating_old_tools() {
    use tokio::time::{Duration, timeout};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let plugin = Mcp::load_with(&json!({"mcpServers":{"demo":{"url":url}}}).to_string()).unwrap();
    let prepare = || async {
        let pack = catalog_for(&plugin, "{}");
        pack.prepare(Preparation::Required).unwrap().await.unwrap();
        pack
    };
    let page = |name: &str, ttl: u64| {
        json!({
            "resultType":"complete", "ttlMs":ttl, "cacheScope":"private",
            "tools":[{"name":name,"inputSchema":{"type":"object"}}]
        })
    };
    timeout(Duration::from_secs(10), async {
        let initial = async {
            reply_once(
                &listener,
                "server/discover",
                json!({
                    "resultType":"complete", "supportedVersions":["2026-07-28"],
                    "capabilities":{"tools":{}}, "ttlMs":0, "cacheScope":"private"
                }),
            )
            .await;
            let mut first = page("first", 60_000);
            first["nextCursor"] = json!("page2");
            reply_once(&listener, "tools/list", first).await;
            reply_once(&listener, "tools/list", page("old", 0)).await;
        };
        let (old, ()) = tokio::join!(prepare(), initial);
        let names = |pack: &dyn Pack| {
            pack.tools()
                .into_iter()
                .filter(|t| t.name.starts_with("demo__"))
                .map(|t| t.name)
                .collect::<Vec<_>>()
        };
        assert_eq!(names(&*old), ["demo__first", "demo__old"]);
        let (a, b, ()) = tokio::join!(
            prepare(),
            prepare(),
            reply_once(&listener, "tools/list", page("new", 60_000))
        );
        // RMCP reuses the still-fresh first page and requests only page two.
        assert_eq!(names(&*a), ["demo__first", "demo__new"]);
        assert_eq!(names(&*b), names(&*a));
        assert_eq!(names(&*prepare().await), names(&*a));
        assert_eq!(names(&*old), ["demo__first", "demo__old"]);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn queued_host_rechecks_the_tool_after_another_host_refreshes_it() {
    use tokio::time::{Duration, timeout};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = json!({"mcpResolvedServers":{"demo":{
        "url":format!("http://{}/mcp", listener.local_addr().unwrap()),
        "maxConcurrentCalls":1,"queueCapacity":1
    }}});
    let plugin = Mcp::load_with(&config.to_string()).unwrap();
    let host = || Access {
        servers: plugin.servers.clone(),
        allowed: BTreeSet::from(["demo".to_owned()]),
        task_scope: None,
        inherit_offline: false,
    };
    let (a, b) = (host(), host());
    let identity = &plugin.servers.connections["demo"].identity;
    let page = |name: &str| {
        json!({
            "resultType":"complete","ttlMs":0,"cacheScope":"private",
            "tools":[{"name":name,"inputSchema":{"type":"object"}}]
        })
    };
    timeout(Duration::from_secs(10), async {
        let server = async {
            reply_once(
                &listener,
                "server/discover",
                json!({
                    "resultType":"complete","supportedVersions":["2026-07-28"],
                    "capabilities":{"tools":{}},"ttlMs":0,"cacheScope":"private"
                }),
            )
            .await;
            reply_once(&listener, "tools/list", page("old")).await;
        };
        a.start_selected();
        let (first, ()) = tokio::join!(a.snapshot(true), server);
        assert!(first.unwrap().lookup("demo", "old").is_some());
        let old = |ready: &server::Ready| ready.catalog.contains_key("old");
        let active = a.dispatch("demo", identity, old).await.unwrap();
        let mut queued = Box::pin(b.dispatch("demo", identity, old));
        assert!(futures_util::poll!(&mut queued).is_pending());
        let full = a.dispatch("demo", identity, old).await.err().unwrap();
        assert!(full.message().contains("not sent"));

        let (next, ()) = tokio::join!(
            a.snapshot(true),
            reply_once(&listener, "tools/list", page("new"))
        );
        assert!(next.unwrap().lookup("demo", "new").is_some());
        drop(active);
        assert_eq!(queued.await.err().unwrap(), unavailable());
        assert!(
            b.dispatch("demo", identity, |r| r.catalog.contains_key("new"))
                .await
                .is_ok()
        );
    })
    .await
    .unwrap();
}

#[test]
fn only_file_configuration_expands_variables() {
    let vars = entry::Vars {
        env: &|_| Some("expanded".into()),
        home: Some("home".into()),
    };
    let config = json!({"url":"https://example.test/mcp",
        "headers":{"X-Test":"${env:NAME}/${userHome}"}});
    for (source, expected) in [
        (entry::Source::File(&vars), "expanded/home"),
        (entry::Source::Resolved, "${env:NAME}/${userHome}"),
    ] {
        let entry::Destination::Remote(server) = entry::parse(&config, source).unwrap() else {
            panic!()
        };
        let header = &server.headers[&reqwest::header::HeaderName::from_static("x-test")];
        assert_eq!(header, expected);
        assert!(header.is_sensitive());
    }
    let local = json!({"command":"python", "cwd":std::env::current_dir().unwrap()});
    assert!(entry::parse(&local, entry::Source::Resolved).is_err());

    let no_cwd = json!({"command":std::env::current_exe().unwrap()});
    assert!(entry::parse(&no_cwd, entry::Source::File(&vars)).is_ok());
    assert_eq!(
        entry::parse(&no_cwd, entry::Source::Resolved)
            .err()
            .unwrap(),
        "resolved MCP entry requires cwd"
    );
}

#[test]
fn required_server_reports_the_problem_without_echoing_configuration() {
    let config = json!({"mcpResolvedServers":{"notes":{
        "url":"https://example.test/?token=private",
        "headers":{"private key":"private value"}
    }}});
    let plugin = Mcp::load_with(&config.to_string()).unwrap();
    let pack = catalog_for(&plugin, "{}");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let error = runtime
        .block_on(pack.prepare(Preparation::Required).unwrap())
        .unwrap_err();
    assert_eq!(error.reason(), "notes: invalid MCP header name");
}

#[test]
fn credentials_and_protocol_headers_stay_out_of_diagnostics() {
    let vars = entry::Vars {
        env: &|_| Some("fixture-secret".into()),
        home: None,
    };
    let parsed = entry::parse(
        &json!({
            "url":"https://example.test/mcp?token=fixture-secret",
            "headers":{"Authorization":"Bearer fixture-secret"}
        }),
        entry::Source::File(&vars),
    )
    .unwrap();
    let entry::Destination::Remote(remote) = parsed else {
        panic!()
    };
    assert!(!format!("{remote:?}").contains("fixture-secret"));
    for invalid in [
        json!({"url":"https://example.test","headers":{"MCP-Session-Id":"fixture-secret"}}),
        json!({"url":"https://example.test","headers":{"mCp-PaRaM-Key":"fixture-secret"}}),
        json!({"url":"https://example.test","headers":{"X-Test":"a","x-test":"b"}}),
        json!({"url":"https://example.test","headers":{"fixture-secret":"a\nb"}}),
        json!({"url":"https://example.test","command":"fixture-secret"}),
        json!({"url":"https://example.test","type":"sse"}),
        json!({"url":"https://user:fixture-secret@example.test"}),
        json!({"command":"test","args":[5]}),
    ] {
        for source in [entry::Source::File(&vars), entry::Source::Resolved] {
            let error = entry::parse(&invalid, source).err().unwrap();
            assert!(!error.contains("fixture-secret"));
        }
    }
}
