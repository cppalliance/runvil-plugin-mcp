use super::*;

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
}

#[test]
fn invalid_entry_is_isolated_and_an_extra_pack_does_not_wait_for_it() {
    let plugin = Mcp::load_with(r#"{"mcpServers":{"broken":{"url":"not-a-url"}}}"#).unwrap();
    assert!(plugin.attach_with(r#"{"servers":["missing"]}"#).is_err());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let required = catalog_for(&plugin, "{}");
    assert!(
        runtime
            .block_on(required.prepare(Preparation::Required).unwrap())
            .is_err()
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

#[test]
fn a_destination_has_one_credential_identity() {
    let config = json!({"mcpServers":{
        "first":{"url":"https://example.test:443","headers":{"Authorization":"one"}},
        "other":{"url":"https://example.test/","headers":{"Authorization":"two"}}
    }});
    assert!(Mcp::load_with(&config.to_string()).is_err());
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
        &vars,
    )
    .unwrap();
    let entry::Destination::Remote(remote) = parsed else {
        panic!()
    };
    assert!(!format!("{remote:?}").contains("fixture-secret"));
    for invalid in [
        json!({"url":"https://example.test","headers":{"MCP-Session-Id":"fixture-secret"}}),
        json!({"url":"https://example.test","command":"fixture-secret"}),
        json!({"url":"https://example.test","type":"sse"}),
        json!({"url":"https://user:fixture-secret@example.test"}),
        json!({"command":"test","args":[5]}),
    ] {
        let error = entry::parse(&invalid, &vars).err().unwrap();
        assert!(!error.contains("fixture-secret"));
    }
}
