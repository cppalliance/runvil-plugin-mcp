use std::collections::BTreeSet;

use runvil_plugin_sdk::{Pack, Plugin, Preparation, ToolInfo};
use serde_json::{Value, json};

use crate::catalog::{
    Access, PROFILES, RunCatalog, TARGETS, local_name, unavailable, valid_namespace,
};
use crate::entry;
use crate::plugin::Mcp;
use crate::script;
use crate::server;

fn mcp_doc(value: Value) -> String {
    json!({"runvil/mcp": value}).to_string()
}

fn catalog_for(plugin: &Mcp, resources: &str) -> Box<dyn Pack> {
    plugin
        .attach_host(resources)
        .unwrap()
        .unwrap()
        .begin_run(resources)
        .unwrap()
        .new_pack("runvil/mcp", resources)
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
    let plugin = Mcp::load("{}").unwrap();
    assert!(!plugin.has_thread());
    assert!(plugin.servers.runtime_handle().is_none());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let attempt = |settings: String, request| {
        let pack = catalog_for(&plugin, &settings);
        let result = runtime.block_on(pack.prepare(request, "{}").unwrap());
        assert_eq!(pack.tools().len(), usize::from(result.is_ok()));
        result.is_ok()
    };
    assert!(attempt("{}".to_owned(), restore(tool(), "greet")));
    assert!(attempt(
        mcp_doc(json!({"allowed":["demo"]})),
        restore(tool(), "greet")
    ));
    assert!(!attempt(
        mcp_doc(json!({"allowed":[]})),
        restore(tool(), "greet")
    ));
    assert!(!attempt(
        mcp_doc(json!({"allowed":["other"]})),
        restore(tool(), "greet")
    ));
    assert!(!attempt("{}".to_owned(), restore(tool(), "write")));
    let mut forged = tool();
    forged.survives_stop = true;
    assert!(!attempt("{}".to_owned(), restore(forged, "greet")));
    assert!(!attempt(
        "{}".to_owned(),
        restore(tool().with_observe_replay(true), "greet")
    ));
    assert!(!attempt(
        "{}".to_owned(),
        restore(tool().with_wire_name("other"), "greet")
    ));
    assert!(!attempt(
        "{}".to_owned(),
        restore(tool().with_output_schema(json!(42)), "greet")
    ));
    let mut oversized = tool();
    oversized.description = "x".repeat(runvil_plugin_sdk::sys::RV_MAX_TOOL_TEXT + 1);
    assert!(!attempt("{}".to_owned(), restore(oversized, "greet")));
}

#[test]
fn server_profiles_preserve_old_recordings_and_match_recorded_routes() {
    let plugin = Mcp::load("{}").unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let restore = |metadata: Value| {
        let pack = catalog_for(&plugin, "{}");
        runtime.block_on(
            pack.prepare(
                Preparation::Restore {
                    tools: vec![tool()],
                    metadata,
                },
                "{}",
            )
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
    let plugin = Mcp::load("{}").unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let restore = |settings: String, metadata: Value, tools: Vec<ToolInfo>| {
        let pack = catalog_for(&plugin, &settings);
        runtime.block_on(
            pack.prepare(Preparation::Restore { tools, metadata }, "{}")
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
    assert_eq!(
        restore("{}".to_owned(), rows.clone(), helpers.clone()).unwrap(),
        rows
    );
    assert!(
        restore(
            mcp_doc(json!({"allowed":[]})),
            rows.clone(),
            helpers.clone()
        )
        .is_err()
    );
    let mut bad = rows.clone();
    bad[TARGETS]["docs"] = json!("bad");
    assert!(restore("{}".to_owned(), bad, helpers.clone()).is_err());
    let mut forged = helpers.clone();
    forged[0].wire_name = Some("advertised".into());
    assert!(restore("{}".to_owned(), rows.clone(), forged).is_err());
    let mut doubled = helpers.clone();
    doubled.push(helpers[0].clone());
    assert!(restore("{}".to_owned(), rows.clone(), doubled).is_err());
    // Reworded helper prose must not break replay; schema or flag changes must.
    let mut reworded = helpers.clone();
    reworded[0].description = "Older wording from a prior plugin release.".into();
    assert_eq!(
        restore("{}".to_owned(), rows.clone(), reworded.clone()).unwrap(),
        rows
    );
    let restored_pack = catalog_for(&plugin, "{}");
    runtime
        .block_on(
            restored_pack
                .prepare(
                    Preparation::Restore {
                        tools: reworded.clone(),
                        metadata: rows.clone(),
                    },
                    "{}",
                )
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
    assert!(restore("{}".to_owned(), rows.clone(), empty_desc).is_err());
    let mut changed_schema = helpers.clone();
    changed_schema[0].input_schema = json!({"type":"object"});
    assert!(restore("{}".to_owned(), rows.clone(), changed_schema).is_err());
    let mut flipped_flag = helpers;
    flipped_flag[0].structured_output = true;
    assert!(restore("{}".to_owned(), rows, flipped_flag).is_err());
}

#[test]
fn settings_and_credentials_reject_malformed_types_and_duplicate_keys() {
    let plugin = Mcp::load(&mcp_doc(
        json!({"servers":{"demo":{"url":"https://example.test/mcp"}}}),
    ))
    .unwrap();
    for bad in ["[]", "null", "true", "42", r#""demo""#] {
        assert!(
            plugin.attach_host(bad).is_err(),
            "expected refusal for {bad}"
        );
    }
    assert!(plugin.attach_host("{}").is_ok());
    assert!(plugin.attach_host(&mcp_doc(json!({"allowed":[]}))).is_ok());

    for bad in [
        r#"{"runvil/mcp":{"deferred":"true"}}"#,
        r#"{"runvil/mcp":{"deferred":null}}"#,
        r#"{"runvil/mcp":{"deferred":1}}"#,
        r#"{"runvil/mcp":{"deferred":false,"deferred":true}}"#,
        r#"{"runvil/mcp":{"servers":{},"servers":{}}}"#,
        r#"{"runvil/mcp":{"resolvedServers":{},"resolvedServers":{}}}"#,
        r#"{"runvil/mcp":{"servers":{"demo":{"url":"https://a.test"},"demo":{"url":"https://b.test"}}}}"#,
        r#"{"runvil/mcp":{"resolvedServers":{"demo":{"url":"https://a.test"},"demo":{"url":"https://b.test"}}}}"#,
        r#"{"runvil/mcp":{"servers":{"demo":{"url":"https://a.test","headers":{"Authorization":"a","Authorization":"b"}}}}}"#,
        r#"{"runvil/mcp":{},"runvil/mcp":{}}"#,
    ] {
        assert!(Mcp::load(bad).is_err(), "expected refusal for {bad}");
    }
    // Unrelated plugin sections may contain keys MCP does not inspect.
    assert!(Mcp::load(r#"{"other":{"x":1,"x":2},"runvil/mcp":{"deferred":true}}"#).is_ok());
}

#[test]
fn namespace_boundaries_match_between_load_and_restore() {
    let max = "a".repeat(256);
    let over = "a".repeat(257);
    assert!(valid_namespace(&max));
    assert!(!valid_namespace(&over));
    assert!(!valid_namespace(""));
    assert!(!valid_namespace("bad\nname"));
    let plugin = Mcp::load("{}").unwrap();
    let owner = plugin.pool.register_owner(None);
    let run_owner = plugin.pool.register_owner(Some(owner));
    let access = Access {
        run: std::sync::Arc::new(crate::plugin::RunState {
            owner_id: run_owner,
            host: std::sync::Arc::new(crate::plugin::HostState {
                owner_id: owner,
                pool: std::sync::Arc::clone(&plugin.pool),
                servers: std::sync::Arc::clone(&plugin.servers),
                runtime_init: std::sync::Arc::new(|| {
                    Err(runvil_plugin_sdk::Refusal::new("unused"))
                }),
                task_scope: None,
                allowed: BTreeSet::new(),
                inherit_offline: true,
            }),
            seq: std::sync::atomic::AtomicU64::new(0),
        }),
        pool: std::sync::Arc::clone(&plugin.pool),
        servers: std::sync::Arc::clone(&plugin.servers),
        allowed: BTreeSet::new(),
        task_scope: None,
        inherit_offline: true,
    };
    let identity = "a".repeat(64);
    assert!(access.validate_target(&max, &identity).is_ok());
    for bad in ["", &over, "bad\nname"] {
        assert!(access.validate_target(bad, &identity).is_err());
        let config = mcp_doc(json!({"servers":{(bad):{"url":"https://example.test/mcp"}}}));
        assert!(Mcp::load(&config).is_err());
    }
}

#[test]
fn empty_tool_description_is_rejected_on_restore() {
    let mut empty = tool();
    empty.description.clear();
    let plugin = Mcp::load("{}").unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let pack = catalog_for(&plugin, "{}");
    assert!(
        runtime
            .block_on(pack.prepare(restore(empty, "greet"), "{}").unwrap())
            .is_err()
    );
}

#[test]
fn restoration_checks_server_identity_and_both_catalog_budgets() {
    let plugin = Mcp::load("{}").unwrap();
    let owner = plugin.pool.register_owner(None);
    let run_owner = plugin.pool.register_owner(Some(owner));
    let access = Access {
        run: std::sync::Arc::new(crate::plugin::RunState {
            owner_id: run_owner,
            host: std::sync::Arc::new(crate::plugin::HostState {
                owner_id: owner,
                pool: std::sync::Arc::clone(&plugin.pool),
                servers: std::sync::Arc::clone(&plugin.servers),
                runtime_init: std::sync::Arc::new(|| {
                    Err(runvil_plugin_sdk::Refusal::new("unused"))
                }),
                task_scope: None,
                allowed: BTreeSet::new(),
                inherit_offline: true,
            }),
            seq: std::sync::atomic::AtomicU64::new(0),
        }),
        pool: std::sync::Arc::clone(&plugin.pool),
        servers: std::sync::Arc::clone(&plugin.servers),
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
    let config = mcp_doc(json!({"servers":{"broken":{"url":"not-a-url"}}}));
    let plugin = Mcp::load(&config).unwrap();
    assert!(
        plugin
            .attach_host(&mcp_doc(json!({
                "servers":{"broken":{"url":"not-a-url"}},
                "allowed":["missing"]
            })))
            .is_err()
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let required = catalog_for(&plugin, &config);
    let refusal = runtime
        .block_on(required.prepare(Preparation::Required, &config).unwrap())
        .unwrap_err();
    assert_eq!(
        refusal.reason(),
        "broken: MCP url must start with http:// or https://"
    );
    let extra = catalog_for(&plugin, &config);
    assert_eq!(
        runtime
            .block_on(extra.prepare(Preparation::Extra, &config).unwrap())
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
    let config = mcp_doc(json!({"deferred":true,"servers":{"demo":{"url":url}}}));
    let plugin = Mcp::load(&config).unwrap();
    let pack = catalog_for(&plugin, &config);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime
        .block_on(pack.prepare(restore(tool(), "greet"), "{}").unwrap())
        .unwrap();
    assert!(plugin.servers.inner.lock().unwrap().entries.is_empty());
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
    let config = mcp_doc(json!({"resolvedServers":{"demo":{"url":url}}}));
    let empty_allowed = mcp_doc(json!({"resolvedServers":{"demo":{"url":url}},"allowed":[]}));
    let plugin = Mcp::load(&config).unwrap();
    assert!(
        plugin
            .attach_host(&mcp_doc(json!({
                "resolvedServers":{"demo":{"url":url}},
                "allowed":["unknown"]
            })))
            .is_err()
    );
    let _empty = catalog_for(&plugin, &empty_allowed);
    let _selected = catalog_for(&plugin, &config);
    let _active = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    assert!(
        timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err()
    );
}

#[test]
fn a_destination_has_one_credential_identity() {
    let config = mcp_doc(json!({"servers":{
        "first":{"url":"https://example.test:443","headers":{"Authorization":"one"}},
        "other":{"url":"https://example.test/","headers":{"Authorization":"two"}}
    }}));
    assert!(Mcp::load(&config).is_err());
    for name in ["first", "other"] {
        let mixed = mcp_doc(json!({
            "servers":{"first":{"url":"https://example.test:443"}},
            "resolvedServers":{(name):{"url":"https://example.test/"}}
        }));
        let error = Mcp::load(&mixed).err().unwrap();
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
    let config = mcp_doc(json!({"servers":{"demo":{"url":url}}}));
    let plugin = Mcp::load(&config).unwrap();
    let prepare = || async {
        let pack = catalog_for(&plugin, &config);
        pack.prepare(Preparation::Required, &config)
            .unwrap()
            .await
            .unwrap();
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
    let config = mcp_doc(json!({"resolvedServers":{"demo":{
        "url":format!("http://{}/mcp", listener.local_addr().unwrap()),
        "maxConcurrentCalls":1,"queueCapacity":1
    }}}));
    let plugin = Mcp::load(&config).unwrap();
    let make_access = || {
        let host = plugin.attach_host(&config).unwrap().unwrap();
        let run = host.begin_run(&config).unwrap();
        let _ = run;
        let owner = plugin.pool.register_owner(None);
        let run_owner = plugin.pool.register_owner(Some(owner));
        let parsed = crate::plugin::Config::parse(&config)
            .unwrap()
            .resolve_entries()
            .unwrap();
        let (key, _, _) = parsed["demo"].as_ref().unwrap();
        let key = key.clone();
        drop(parsed);
        let runtime_handle = plugin.servers.runtime_handle().unwrap();
        plugin.pool.update_owner(
            run_owner,
            1,
            std::collections::BTreeMap::from([("demo".into(), key.clone())]),
        );
        let access = Access {
            run: std::sync::Arc::new(crate::plugin::RunState {
                owner_id: run_owner,
                host: std::sync::Arc::new(crate::plugin::HostState {
                    owner_id: owner,
                    pool: std::sync::Arc::clone(&plugin.pool),
                    servers: std::sync::Arc::clone(&plugin.servers),
                    runtime_init: std::sync::Arc::new(move || Ok(runtime_handle.clone())),
                    task_scope: None,
                    allowed: BTreeSet::from(["demo".to_owned()]),
                    inherit_offline: false,
                }),
                seq: std::sync::atomic::AtomicU64::new(1),
            }),
            pool: std::sync::Arc::clone(&plugin.pool),
            servers: std::sync::Arc::clone(&plugin.servers),
            allowed: BTreeSet::from(["demo".to_owned()]),
            task_scope: None,
            inherit_offline: false,
        };
        (access, key)
    };
    let (a, key) = make_access();
    let (b, _) = make_access();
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
        let (first, ()) = tokio::join!(a.snapshot(true, &config), server);
        let snap = first.unwrap();
        assert!(snap.lookup("demo", "old").is_some());
        let (ck, cg, he, re) = snap.conn_keys["demo"].clone();
        let identity = snap.targets["demo"].clone();
        let old = |ready: &server::Ready| ready.catalog.contains_key("old");
        let active = a
            .dispatch(
                crate::catalog::DispatchTarget {
                    namespace: "demo",
                    identity: &identity,
                    conn_key: &ck,
                    expected_gen: cg,
                    expected_epochs: (he, re),
                },
                &config,
                old,
            )
            .await
            .unwrap();
        let (b_ck, b_cg, b_he, b_re) = {
            let (bhe, bre) = b.pool.epochs(b.run.owner_id, "demo");
            (key.clone(), cg, bhe, bre)
        };
        let mut queued = Box::pin(b.dispatch(
            crate::catalog::DispatchTarget {
                namespace: "demo",
                identity: &identity,
                conn_key: &b_ck,
                expected_gen: b_cg,
                expected_epochs: (b_he, b_re),
            },
            &config,
            old,
        ));
        assert!(futures_util::poll!(&mut queued).is_pending());
        let full = a
            .dispatch(
                crate::catalog::DispatchTarget {
                    namespace: "demo",
                    identity: &identity,
                    conn_key: &ck,
                    expected_gen: cg,
                    expected_epochs: (he, re),
                },
                &config,
                old,
            )
            .await
            .err()
            .unwrap();
        assert!(full.message().contains("not sent"));

        let (next, ()) = tokio::join!(
            a.snapshot(true, &config),
            reply_once(&listener, "tools/list", page("new"))
        );
        assert!(next.unwrap().lookup("demo", "new").is_some());
        drop(active);
        assert_eq!(queued.await.err().unwrap(), unavailable());
        assert!(
            b.dispatch(
                crate::catalog::DispatchTarget {
                    namespace: "demo",
                    identity: &identity,
                    conn_key: &b_ck,
                    expected_gen: b_cg,
                    expected_epochs: (b_he, b_re),
                },
                &config,
                |r| r.catalog.contains_key("new"),
            )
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
    let config = mcp_doc(json!({"resolvedServers":{"notes":{
        "url":"https://example.test/?token=private",
        "headers":{"private key":"private value"}
    }}}));
    let plugin = Mcp::load(&config).unwrap();
    let pack = catalog_for(&plugin, &config);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let error = runtime
        .block_on(pack.prepare(Preparation::Required, &config).unwrap())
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

#[tokio::test]
async fn http_fake_clock_30_90_200_reuses_fresh_ttl_and_refreshes_expired_or_evicted() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::time::{Duration, timeout};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let discovers = std::sync::Arc::new(AtomicUsize::new(0));
    let lists = std::sync::Arc::new(AtomicUsize::new(0));
    let ttl_ms = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(300_000));
    let (d_cnt, l_cnt, ttl_cfg) = (
        std::sync::Arc::clone(&discovers),
        std::sync::Arc::clone(&lists),
        std::sync::Arc::clone(&ttl_ms),
    );
    let server = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            let (d_cnt, l_cnt, ttl_cfg) = (
                std::sync::Arc::clone(&d_cnt),
                std::sync::Arc::clone(&l_cnt),
                std::sync::Arc::clone(&ttl_cfg),
            );
            tokio::spawn(async move {
                let mut socket = BufReader::new(socket);
                let mut length = None;
                loop {
                    let mut line = String::new();
                    if socket.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((n, v)) = line.split_once(':')
                        && n.eq_ignore_ascii_case("content-length")
                    {
                        length = v.trim().parse::<usize>().ok();
                    }
                }
                let Some(len) = length else { return };
                let mut body = vec![0; len];
                if socket.read_exact(&mut body).await.is_err() {
                    return;
                }
                let Ok(req) = serde_json::from_slice::<Value>(&body) else {
                    return;
                };
                let result = match req["method"].as_str().unwrap_or("") {
                    "server/discover" => {
                        d_cnt.fetch_add(1, Ordering::SeqCst);
                        json!({
                            "resultType":"complete","supportedVersions":["2026-07-28"],
                            "capabilities":{"tools":{}},"ttlMs":0,"cacheScope":"private"
                        })
                    }
                    "tools/list" => {
                        l_cnt.fetch_add(1, Ordering::SeqCst);
                        json!({
                            "resultType":"complete",
                            "ttlMs": ttl_cfg.load(Ordering::SeqCst),
                            "cacheScope":"private",
                            "tools":[{"name":"ping","inputSchema":{"type":"object"}}]
                        })
                    }
                    _ => return,
                };
                let resp = json!({"jsonrpc":"2.0","id":req["id"],"result":result}).to_string();
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp}",
                    resp.len()
                );
                let _ = socket.write_all(http.as_bytes()).await;
            });
        }
    });

    let clock = crate::cache::FakeClock::new();
    let warm_cfg = mcp_doc(json!({"servers":{"warm":{"url":url}}}));
    let dyn_cfg = mcp_doc(json!({"servers":{"dyn_short":{"url":url}}}));
    let plugin = Mcp::load_with_clock(&warm_cfg, clock.clone()).unwrap();
    assert!(plugin.pool.is_pinned("warm"));
    assert!(!plugin.pool.is_pinned("dyn_short"));

    timeout(Duration::from_secs(10), async {
        // Warmup runs with zero owners; preparing reuses it without extra list.
        let p0 = catalog_for(&plugin, &warm_cfg);
        p0.prepare(Preparation::Required, &warm_cfg)
            .unwrap()
            .await
            .unwrap();
        assert_eq!(lists.load(Ordering::SeqCst), 1);
        drop(p0);
        // Release the owner by dropping pack, run, host inside catalog_for already happened.
        clock.advance(Duration::from_secs(30));
        let (_, aborts) = plugin.pool.reap_due();
        assert!(aborts.is_empty());
        assert_eq!(discovers.load(Ordering::SeqCst), 1);

        // At 90s idle, connection closes at 60s; 5-minute TTL-only catalog survives.
        clock.advance(Duration::from_secs(60));
        let (_, aborts) = plugin.pool.reap_due();
        for a in aborts {
            a.abort();
        }
        assert_eq!(discovers.load(Ordering::SeqCst), 1); // idle expiry sends zero traffic
        let p90 = catalog_for(&plugin, &warm_cfg);
        p90.prepare(Preparation::Required, &warm_cfg)
            .unwrap()
            .await
            .unwrap();
        assert_eq!(discovers.load(Ordering::SeqCst), 2);
        assert_eq!(lists.load(Ordering::SeqCst), 1); // skipped tools/list!
        drop(p90);

        // Dynamic server with 30s TTL: at 90s idle it refreshes tools/list.
        ttl_ms.store(30_000, Ordering::SeqCst);
        let d0 = catalog_for(&plugin, &dyn_cfg);
        d0.prepare(Preparation::Required, &dyn_cfg)
            .unwrap()
            .await
            .unwrap();
        assert_eq!(lists.load(Ordering::SeqCst), 2);
        drop(d0);
        clock.advance(Duration::from_secs(90));
        for a in plugin.pool.reap_due().1 {
            a.abort();
        }
        let d90 = catalog_for(&plugin, &dyn_cfg);
        d90.prepare(Preparation::Required, &dyn_cfg)
            .unwrap()
            .await
            .unwrap();
        assert_eq!(lists.load(Ordering::SeqCst), 3);
        drop(d90);

        // At 200s idle, dynamic catalog is evicted while pinned warm slot remains.
        clock.advance(Duration::from_secs(200));
        for a in plugin.pool.reap_due().1 {
            a.abort();
        }
        assert!(plugin.pool.is_pinned("warm"));
        assert_eq!(plugin.pool.snapshot_counts(), (0, 1, 0));
    })
    .await
    .unwrap();
    server.abort();
}

#[tokio::test]
async fn stdio_fake_clock_90s_reuses_fresh_ttl_and_refreshes_list_changed() {
    use tokio::time::{Duration, timeout};
    let Some(python) = ["python3", "python"].into_iter().find_map(|bin| {
        let out = std::process::Command::new(if cfg!(windows) { "where.exe" } else { "which" })
            .arg(bin)
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let line = String::from_utf8_lossy(&out.stdout)
            .lines()
            .next()?
            .trim()
            .to_owned();
        (!line.is_empty()).then_some(line)
    }) else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let counts = dir.path().join("counts.txt");
    let script = dir.path().join("srv.py");
    std::fs::write(
        &script,
        r#"import json, sys, pathlib
log = pathlib.Path(sys.argv[1])
list_changed = sys.argv[2] == "1"
def bump(kind):
    with log.open("a", encoding="utf-8") as f: f.write(kind + "\n")
bump("launch")
for line in sys.stdin:
    line = line.strip()
    if not line: continue
    req = json.loads(line)
    m = req.get("method", "")
    rid = req.get("id")
    if rid is None: continue
    if m == "server/discover":
        bump("discover")
        caps = {"tools": {"listChanged": True} if list_changed else {}}
        res = {"resultType":"complete","supportedVersions":["2026-07-28"],"capabilities":caps,"ttlMs":0,"cacheScope":"private"}
    elif m == "tools/list":
        bump("list")
        res = {"resultType":"complete","ttlMs":300000,"cacheScope":"private","tools":[{"name":"ping","inputSchema":{"type":"object"}}]}
    elif m == "subscriptions/listen":
        bump("subscribe")
        res = {"resultType":"complete"}
    else:
        continue
    sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":rid,"result":res}) + "\n")
    sys.stdout.flush()
"#,
    )
    .unwrap();
    let count = |kind: &str| {
        std::fs::read_to_string(&counts)
            .unwrap_or_default()
            .lines()
            .filter(|l| *l == kind)
            .count()
    };

    let mut child_env = serde_json::Map::new();
    if let Ok(ld) = std::env::var("LD_LIBRARY_PATH") {
        child_env.insert("LD_LIBRARY_PATH".into(), json!(ld));
    }

    for list_changed in [false, true] {
        let _ = std::fs::remove_file(&counts);
        let cfg = mcp_doc(json!({"resolvedServers":{"local":{
            "command": python,
            "args": [script.to_str().unwrap(), counts.to_str().unwrap(), if list_changed { "1" } else { "0" }],
            "cwd": dir.path().to_str().unwrap(),
            "env": child_env
        }}}));
        let clock = crate::cache::FakeClock::new();
        let plugin = Mcp::load_with_clock(&cfg, clock.clone()).unwrap();
        timeout(Duration::from_secs(10), async {
            let p0 = catalog_for(&plugin, &cfg);
            p0.prepare(Preparation::Required, &cfg)
                .unwrap()
                .await
                .unwrap();
            assert_eq!(count("launch"), 1);
            assert_eq!(count("list"), 1);
            drop(p0);
            clock.advance(Duration::from_secs(90));
            for a in plugin.pool.reap_due().1 {
                a.abort();
            }
            let p90 = catalog_for(&plugin, &cfg);
            p90.prepare(Preparation::Required, &cfg)
                .unwrap()
                .await
                .unwrap();
            assert_eq!(count("launch"), 2);
            assert_eq!(count("discover"), 2);
            assert_eq!(count("list"), if list_changed { 2 } else { 1 });
            if list_changed {
                assert_eq!(count("subscribe"), 2);
            }
        })
        .await
        .unwrap();
    }
}

#[derive(Default)]
struct Traffic {
    submissions: std::sync::Mutex<Vec<Value>>,
    polls: std::sync::atomic::AtomicUsize,
}

async fn review_server(traffic: std::sync::Arc<Traffic>) -> (String, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            let traffic = traffic.clone();
            tokio::spawn(async move {
                let mut socket = BufReader::new(socket);
                let mut length = None;
                let mut auth = String::new();
                loop {
                    let mut line = String::new();
                    if socket.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((n, v)) = line.split_once(':') {
                        if n.eq_ignore_ascii_case("content-length") {
                            length = v.trim().parse::<usize>().ok();
                        } else if n.eq_ignore_ascii_case("authorization") {
                            auth = v.trim().to_owned();
                        }
                    }
                }
                let Some(len) = length else { return };
                let mut body = vec![0; len];
                if socket.read_exact(&mut body).await.is_err() {
                    return;
                }
                let Ok(req) = serde_json::from_slice::<Value>(&body) else {
                    return;
                };
                let result = match req["method"].as_str().unwrap_or("") {
                    "server/discover" => json!({
                        "resultType":"complete","supportedVersions":["2026-07-28"],
                        "capabilities":{"tools":{},"extensions":{"io.modelcontextprotocol/tasks":{}}},"ttlMs":0,"cacheScope":"private"
                    }),
                    "tools/list" => json!({
                        "resultType":"complete","ttlMs":60000,"cacheScope":"private",
                        "tools":[{"name":if auth.contains("token-b") { "tool_b" } else { "tool_a" },"inputSchema":{"type":"object"}}]
                    }),
                    "tools/call" => {
                        traffic
                            .submissions
                            .lock()
                            .unwrap()
                            .push(req["params"].clone());
                        if req["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"]["extensions"]["io.modelcontextprotocol/tasks"].is_object() {
                            let now = jiff::Timestamp::now().to_string();
                            json!({"resultType":"task","taskId":"private-id","status":"working",
                                "createdAt":now,"lastUpdatedAt":now,"ttlMs":60000,"pollIntervalMs":100})
                        } else {
                            json!({
                                "content":[{"type":"text","text":if auth.contains("token-b") { "ok_b" } else { "ok_a" }}]
                            })
                        }
                    }
                    "tasks/get" => {
                        traffic
                            .polls
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let now = jiff::Timestamp::now().to_string();
                        json!({"taskId":"private-id","status":"completed","createdAt":now,"lastUpdatedAt":now,
                            "result":{"resultType":"complete","content":[{"type":"text","text":"done"}]}})
                    }
                    _ => return,
                };
                let resp = json!({"jsonrpc":"2.0","id":req["id"],"result":result}).to_string();
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp}",
                    resp.len()
                );
                let _ = socket.write_all(http.as_bytes()).await;
            });
        }
    });

    (url, server)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_hosts_distinct_creds_and_a_b_a_revert_via_plugin_api() {
    let traffic = std::sync::Arc::new(Traffic::default());
    let (url, server) = review_server(traffic.clone()).await;
    let cfg_a = mcp_doc(
        json!({"resolvedServers":{"demo":{"url":url,"headers":{"Authorization":"Bearer token-a"}}}}),
    );
    let cfg_b = mcp_doc(
        json!({"resolvedServers":{"demo":{"url":url,"headers":{"Authorization":"Bearer token-b"}}}}),
    );
    // Exercise the testing Host across a credential rotation during review.
    let loaded = runvil_plugin_sdk::testing::load_with::<Mcp>("{}").unwrap();
    let host_a = loaded.attach_with(&cfg_a).unwrap();
    let host_b = loaded.attach_with(&cfg_b).unwrap();
    let run_a1 = host_a.begin_run_with(&cfg_a).unwrap();
    let pack_a1 = run_a1
        .new_pack_with("runvil/mcp", &cfg_a)
        .unwrap()
        .with_resources(cfg_a.clone());
    assert!(pack_a1.tools().iter().any(|t| t.name == "demo__tool_a"));
    let run_b = host_b.begin_run_with(&cfg_b).unwrap();
    let pack_b = run_b
        .new_pack_with("runvil/mcp", &cfg_b)
        .unwrap()
        .with_resources(cfg_b.clone());
    assert!(pack_b.tools().iter().any(|t| t.name == "demo__tool_b"));
    let mut pending = pack_a1
        .start("demo__tool_a", "{}")
        .with_approval(|_| runvil_plugin_sdk::testing::Decision::AllowOnce);
    assert!(pending.step().unwrap().is_none());
    // Rotate Host A -> B -> A: Host A's old A route is superseded while Host B stays unaffected.
    let run_a2 = host_a.begin_run_with(&cfg_b).unwrap();
    let pack_a2 = run_a2
        .new_pack_with("runvil/mcp", &cfg_b)
        .unwrap()
        .with_resources(cfg_b.clone());
    assert!(pack_a2.tools().iter().any(|t| t.name == "demo__tool_b"));
    let run_a3 = host_a.begin_run_with(&cfg_a).unwrap();
    let pack_a3 = run_a3
        .new_pack_with("runvil/mcp", &cfg_a)
        .unwrap()
        .with_resources(cfg_a.clone());
    assert!(pack_a3.tools().iter().any(|t| t.name == "demo__tool_a"));
    // Host A's old tool_a call is rejected (superseded epoch), while Host B's tool_b still dispatches.
    assert!(pending.run().unwrap().is_err());
    assert!(
        pack_a1
            .start("demo__tool_a", "{}")
            .with_approval(|_| panic!("stale route"))
            .run()
            .unwrap()
            .is_err()
    );
    assert!(traffic.submissions.lock().unwrap().is_empty());
    let b_res = pack_b.call("demo__tool_b", "{}").unwrap();
    assert!(b_res.is_ok(), "pack_b failed: {b_res:?}");
    let b_out = b_res.unwrap();
    assert!(b_out.text().contains("ok_b"));
    let a3_out = pack_a3.call("demo__tool_a", "{}").unwrap().unwrap();
    assert!(a3_out.text().contains("ok_a"));
    assert_eq!(traffic.submissions.lock().unwrap().len(), 2);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_new_submissions_request_review() {
    use runvil_plugin_sdk::{Caller, PermissionRequest, testing::Decision};
    use std::sync::{Arc, Mutex, atomic::Ordering};

    let traffic = Arc::new(Traffic::default());
    let (url, server) = review_server(traffic.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let receipts = dir.path().canonicalize().unwrap().join("receipts");
    let cfg = mcp_doc(json!({"taskDirectory":receipts,
        "resolvedServers":{"demo":{"url":url,"headers":{"Authorization":"Bearer token-a"}}}}));
    let loaded = runvil_plugin_sdk::testing::load_with::<Mcp>(&cfg).unwrap();
    let host = loaded.attach_with(&cfg).unwrap();
    let run = host.begin_run_with(&cfg).unwrap();
    let pack = run
        .new_pack_with("runvil/mcp", &cfg)
        .unwrap()
        .with_resources(&cfg);
    let offline = run
        .new_pack_with("runvil/mcp", &cfg)
        .unwrap()
        .with_resources("{}");
    assert!(
        offline
            .start("demo__tool_a", "{}")
            .with_approval(|_| panic!("offline"))
            .run()
            .unwrap()
            .is_err()
    );
    let mut cancelled = pack
        .start("demo__tool_a", "{}")
        .with_approval(|_| Decision::AllowOnce);
    assert!(cancelled.step().unwrap().is_none());
    drop(cancelled);
    // Escaping this JSON for the permission envelope exceeds its byte limit.
    let large =
        json!({"text":"\"".repeat(runvil_plugin_sdk::sys::RV_MAX_TOOL_JSON / 3)}).to_string();
    assert!(
        pack.start("demo__tool_a", &large)
            .with_approval(|_| panic!("oversized"))
            .run()
            .unwrap()
            .is_err()
    );
    for (tool, args, caller) in [
        (
            "structured",
            r#"{"server":"demo","tool":"tool_a"}"#,
            Caller::Model,
        ),
        (
            "task",
            r#"{"server":"demo","tool":"missing"}"#,
            Caller::Script,
        ),
        (
            "structured",
            r#"{"server":"demo","tool":"tool_a","arguments":[]}"#,
            Caller::Script,
        ),
    ] {
        assert!(
            pack.start(tool, args)
                .with_caller(caller)
                .with_approval(|_| panic!("invalid request"))
                .run()
                .unwrap()
                .is_err()
        );
    }
    let arguments = json!({"data":[null,true,{"text":"quote\"\nline"}],"n":42});
    let lua = json!({"server":"demo","tool":"tool_a","arguments":arguments}).to_string();
    let questions = Arc::new(Mutex::new(Vec::new()));
    let mut count = 0;
    for (tool, args, caller) in [
        ("demo__tool_a", arguments.to_string(), Caller::Model),
        ("structured", lua.clone(), Caller::Script),
        ("task", lua.clone(), Caller::Script),
        ("start_task", lua, Caller::Script),
    ] {
        for decision in [Decision::Deny, Decision::AllowOnce] {
            let log = questions.clone();
            let answer = pack
                .start(tool, &args)
                .with_caller(caller)
                .with_approval(move |request| {
                    log.lock().unwrap().push(request.clone());
                    decision
                })
                .run()
                .unwrap();
            assert_eq!(
                std::mem::take(&mut *questions.lock().unwrap()),
                [PermissionRequest::new("mcp.call", "demo")
                    .detail("Tool", "tool_a")
                    .detail("Arguments", arguments.to_string())]
            );
            if matches!(decision, Decision::Deny) {
                assert!(answer.is_err());
            } else {
                count += 1;
                let out = answer.unwrap();
                if tool == "start_task" {
                    let result = pack
                        .start("resume_task", out.text())
                        .with_caller(Caller::Script)
                        .with_approval(|_| panic!("resume must only poll"))
                        .run()
                        .unwrap()
                        .unwrap();
                    assert!(result.text().contains("done"));
                }
                let sent = traffic.submissions.lock().unwrap();
                assert_eq!(sent[count - 1]["name"], "tool_a");
                assert_eq!(sent[count - 1]["arguments"], arguments);
            }
            assert_eq!(traffic.submissions.lock().unwrap().len(), count);
        }
    }
    assert_eq!(traffic.polls.load(Ordering::SeqCst), 2);
    assert!(pack.call("demo__tool_a", &large).unwrap().is_ok());
    assert_eq!(traffic.submissions.lock().unwrap().len(), count + 1);
    server.abort();
}
