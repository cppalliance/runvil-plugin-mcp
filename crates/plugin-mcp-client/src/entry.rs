//! The `mcp.json` entry a server is installed from: its shape, its
//! variables, and its headers.

use std::collections::HashMap;
use std::fmt;

use reqwest::header::{HeaderName, HeaderValue};
type Error = String;
use serde_json::{Map, Value};

/// Headers rmcp owns, in lowercase. rmcp refuses one of them only on the
/// first request, so the entry is refused here instead.
const RESERVED_HEADERS: [&str; 10] = [
    "accept",
    "mcp-session-id",
    "last-event-id",
    "mcp-protocol-version",
    "mcp-method",
    "mcp-name",
    "host",
    "content-type",
    "content-length",
    "transfer-encoding",
];

/// A remote server: where it is and the headers every request carries.
pub(crate) struct RemoteEntry {
    pub(crate) url: String,
    pub(crate) headers: HashMap<HeaderName, HeaderValue>,
}

impl fmt::Debug for RemoteEntry {
    /// Names the header keys only, because a header value may be a secret.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut keys: Vec<&str> = self.headers.keys().map(HeaderName::as_str).collect();
        keys.sort_unstable();
        f.debug_struct("RemoteEntry")
            .field("header_keys", &keys)
            .finish_non_exhaustive()
    }
}

/// Reads variables for [`expand`]: the environment, then the home
/// directory. Both are parameters so a test sets them without touching the
/// process.
pub(crate) struct Vars<'a> {
    pub(crate) env: &'a dyn Fn(&str) -> Option<String>,
    pub(crate) home: Option<String>,
}

fn make_refuse_error(text: impl Into<String>) -> Error {
    text.into()
}

pub(crate) enum Destination {
    Remote(RemoteEntry),
    Local(Local),
}

pub(crate) struct Local {
    command: std::path::PathBuf,
    args: Vec<String>,
    cwd: std::path::PathBuf,
    env: HashMap<String, String>,
}

impl Local {
    pub(crate) fn launch(&self) -> Result<rmcp::transport::TokioChildProcess, String> {
        use rmcp::transport::child_process::process_wrap;
        let mut command = tokio::process::Command::new(&self.command);
        command
            .args(&self.args)
            .env_clear()
            .envs(&self.env)
            .current_dir(&self.cwd)
            .kill_on_drop(true);
        #[cfg(windows)]
        command.creation_flags(0x0800_0000);
        let mut cmd = process_wrap::tokio::CommandWrap::from(command);
        #[cfg(windows)]
        cmd.wrap(process_wrap::tokio::JobObject);
        #[cfg(unix)]
        cmd.wrap(process_wrap::tokio::ProcessGroup::leader());
        rmcp::transport::TokioChildProcess::builder(cmd)
            .stderr(std::process::Stdio::null())
            .spawn()
            .map(|(child, _)| child)
            .map_err(|_| "MCP process could not start".to_owned())
    }
}

impl Destination {
    pub(crate) fn identity(&self) -> String {
        use sha2::{Digest, Sha256};
        let address = match self {
            Self::Remote(e) => serde_json::json!(["http", e.url]),
            Self::Local(e) => serde_json::json!(["stdio", e.command, e.args, e.cwd]),
        };
        crate::hex(&Sha256::digest(address.to_string().as_bytes()))
    }
}

/// Parses an already-resolved entry supplied by the Host (`mcpResolvedServers`).
/// Performs zero variable expansion and zero `PATH` lookups so approved
/// destinations and credentials cannot shift after KeyStore verification.
pub(crate) fn parse_resolved(config: &Value) -> Result<Destination, String> {
    let entry = config.as_object().ok_or_else(|| {
        make_refuse_error("a resolved MCP entry must be a JSON object with `url` or `command`")
    })?;
    match (entry.contains_key("url"), entry.contains_key("command")) {
        (true, true) => Err(make_refuse_error(
            "an MCP entry has `url` or `command`, and this one has both",
        )),
        (false, false) => Err(make_refuse_error(
            "an MCP entry needs `url` for a remote server or `command` for a local one",
        )),
        (false, true) => parse_resolved_local(entry).map(Destination::Local),
        (true, false) => parse_resolved_remote(entry).map(Destination::Remote),
    }
}

fn parse_resolved_local(entry: &Map<String, Value>) -> Result<Local, Error> {
    check_local_shape(entry)?;
    let command_raw = string_field(entry, "command")?.unwrap_or_default();
    let command = std::path::PathBuf::from(command_raw);
    if !command.is_absolute() || !command.is_file() {
        return Err(make_refuse_error(
            "resolved MCP executable must be an existing absolute file",
        ));
    }
    if cfg!(windows)
        && !command
            .extension()
            .is_some_and(|v| v.eq_ignore_ascii_case("exe"))
    {
        return Err(make_refuse_error(
            "specify an executable .exe and literal arguments",
        ));
    }
    let cwd_raw = string_field(entry, "cwd")?
        .ok_or_else(|| make_refuse_error("resolved MCP entry requires `cwd`"))?;
    let cwd = std::path::PathBuf::from(cwd_raw);
    if !cwd.is_absolute() || !cwd.is_dir() {
        return Err(make_refuse_error(
            "resolved MCP working directory must be an existing absolute directory",
        ));
    }
    let args = entry
        .get("args")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|a| a.as_str().unwrap_or_default().to_owned())
        .collect();
    let mut env = HashMap::new();
    if let Some(values) = entry.get("env") {
        for pair in string_map(values, "env")? {
            let (k, v) = pair?;
            env.insert(k.to_owned(), v.to_owned());
        }
    }
    Ok(Local {
        command,
        args,
        cwd,
        env,
    })
}

fn parse_resolved_remote(entry: &Map<String, Value>) -> Result<RemoteEntry, Error> {
    if entry.get("type").and_then(Value::as_str) == Some("sse") {
        return Err(make_refuse_error(
            "type `sse` is the legacy MCP transport, and only Streamable HTTP is supported",
        ));
    }
    let url = string_field(entry, "url")?.unwrap_or_default();
    let scheme_ok = ["http://", "https://"].iter().any(|scheme| {
        url.get(..scheme.len())
            .is_some_and(|s| s.eq_ignore_ascii_case(scheme))
    });
    if !scheme_ok {
        return Err(make_refuse_error(
            "`url` must start with http:// or https://",
        ));
    }
    let parsed = reqwest::Url::parse(url).map_err(|_| make_refuse_error("invalid MCP URL"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() || parsed.fragment().is_some() {
        return Err(make_refuse_error(
            "MCP URLs cannot have user information or fragments",
        ));
    }
    let mut headers = HashMap::new();
    if let Some(value) = entry.get("headers") {
        for item in string_map(value, "headers")? {
            let (key, raw) = item?;
            let name = HeaderName::from_bytes(key.as_bytes()).map_err(|_| {
                make_refuse_error(format!("header `{key}` is not a valid header name"))
            })?;
            if RESERVED_HEADERS.contains(&name.as_str()) {
                return Err(make_refuse_error(format!(
                    "header `{key}` is set by the MCP client, so `headers` may not name it"
                )));
            }
            let mut val = HeaderValue::from_str(raw).map_err(|_| {
                make_refuse_error(format!(
                    "header `{key}` has a value that is not a valid header value"
                ))
            })?;
            val.set_sensitive(true);
            if headers.insert(name, val).is_some() {
                return Err(make_refuse_error(format!(
                    "header `{key}` is set more than once"
                )));
            }
        }
    }
    Ok(RemoteEntry {
        url: parsed.to_string(),
        headers,
    })
}

pub(crate) fn parse(config: &Value, vars: &Vars<'_>) -> Result<Destination, String> {
    let entry = config.as_object().ok_or_else(|| {
        make_refuse_error("an MCP entry must be a JSON object with `url`, or with `command`")
    })?;
    match (entry.contains_key("url"), entry.contains_key("command")) {
        (true, true) => Err(make_refuse_error(
            "an MCP entry has `url` or `command`, and this one has both",
        )),
        (false, false) => Err(make_refuse_error(
            "an MCP entry needs `url` for a remote server or `command` for a local one, and this one has neither",
        )),
        (false, true) => {
            check_local_shape(entry)?;
            let program = expand(string_field(entry, "command")?.unwrap_or_default(), vars)?;
            let cwd = match string_field(entry, "cwd")? {
                Some(dir) => std::path::PathBuf::from(expand(dir, vars)?),
                None => {
                    std::env::current_dir().map_err(|_| "MCP process directory is unavailable")?
                }
            }
            .canonicalize()
            .map_err(|_| "MCP process directory does not exist")?;
            let path = std::path::PathBuf::from(&program);
            let command = if path.components().count() > 1 {
                cwd.join(path)
            } else {
                std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
                    .filter(|p| p.is_absolute())
                    .flat_map(|dir| {
                        [
                            dir.join(&program),
                            dir.join(format!("{program}{}", std::env::consts::EXE_SUFFIX)),
                        ]
                    })
                    .find(|file| file.is_file())
                    .ok_or("MCP command was not found on PATH")?
            }
            .canonicalize()
            .map_err(|_| "MCP executable does not exist")?;
            if cfg!(windows)
                && !command
                    .extension()
                    .is_some_and(|v| v.eq_ignore_ascii_case("exe"))
            {
                return Err("specify an executable .exe and literal arguments".into());
            }
            let args = entry
                .get("args")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .map(|a| expand(a.as_str().unwrap_or_default(), vars))
                .collect::<Result<Vec<_>, _>>()?;
            let mut env = HashMap::new();
            if let Some(values) = entry.get("env") {
                for pair in string_map(values, "env")? {
                    let (k, v) = pair?;
                    env.insert(k.to_owned(), expand(v, vars)?);
                }
            }
            Ok(Destination::Local(Local {
                command,
                args,
                cwd,
                env,
            }))
        }
        (true, false) => parse_remote(entry, vars).map(Destination::Remote),
    }
}

/// Checks the value types of a local entry's fields, so a malformed one is
/// named as malformed. No variable is resolved.
fn check_local_shape(entry: &Map<String, Value>) -> Result<(), Error> {
    string_field(entry, "command")?;
    if let Some(args) = entry.get("args") {
        let all_strings = args
            .as_array()
            .is_some_and(|items| items.iter().all(Value::is_string));
        if !all_strings {
            return Err(make_refuse_error("`args` must be an array of strings"));
        }
    }
    if let Some(env) = entry.get("env") {
        for item in string_map(env, "env")? {
            item?;
        }
    }
    string_field(entry, "cwd")?;
    Ok(())
}

fn parse_remote(entry: &Map<String, Value>, vars: &Vars<'_>) -> Result<RemoteEntry, Error> {
    if entry.get("type").and_then(Value::as_str) == Some("sse") {
        return Err(make_refuse_error(
            "type `sse` is the legacy MCP transport, and only Streamable HTTP is supported",
        ));
    }
    let url = string_field(entry, "url")?.unwrap_or_default();
    // lint-allow(flattened-error): expand returns a String reason with no source chain
    let url = expand(url, vars).map_err(|why| make_refuse_error(format!("`url` {why}")))?;
    let scheme_ok = ["http://", "https://"].iter().any(|scheme| {
        url.get(..scheme.len())
            .is_some_and(|s| s.eq_ignore_ascii_case(scheme))
    });
    if !scheme_ok {
        return Err(make_refuse_error(
            "`url` must start with http:// or https://",
        ));
    }
    let parsed = reqwest::Url::parse(&url).map_err(|_| make_refuse_error("invalid MCP URL"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() || parsed.fragment().is_some() {
        return Err(make_refuse_error(
            "MCP URLs cannot have user information or fragments",
        ));
    }
    let url = parsed.to_string();
    let mut headers = HashMap::new();
    if let Some(value) = entry.get("headers") {
        for item in string_map(value, "headers")? {
            let (key, raw) = item?;
            let (name, value) = header(key, raw, vars)?;
            if headers.insert(name, value).is_some() {
                return Err(make_refuse_error(format!(
                    "header `{key}` is set more than once"
                )));
            }
        }
    }
    Ok(RemoteEntry { url, headers })
}

/// One header: a valid name that rmcp does not own, and a valid value
/// with its variables resolved. The value is marked sensitive, so no
/// `Debug` output shows it.
fn header(key: &str, raw: &str, vars: &Vars<'_>) -> Result<(HeaderName, HeaderValue), Error> {
    let name = HeaderName::from_bytes(key.as_bytes())
        .map_err(|_| make_refuse_error(format!("header `{key}` is not a valid header name")))?;
    if RESERVED_HEADERS.contains(&name.as_str()) {
        return Err(make_refuse_error(format!(
            "header `{key}` is set by the MCP client, so `headers` may not name it"
        )));
    }
    let text =
        // lint-allow(flattened-error): expand returns a String reason with no source chain
        expand(raw, vars).map_err(|why| make_refuse_error(format!("header `{key}` {why}")))?;
    let mut value = HeaderValue::from_str(&text).map_err(|_| {
        make_refuse_error(format!(
            "header `{key}` has a value that is not a valid header value"
        ))
    })?;
    value.set_sensitive(true);
    Ok((name, value))
}

/// The string at `field`, or `None` when it is absent.
fn string_field<'a>(entry: &'a Map<String, Value>, field: &str) -> Result<Option<&'a str>, Error> {
    match entry.get(field) {
        None => Ok(None),
        Some(Value::String(text)) => Ok(Some(text)),
        Some(_) => Err(make_refuse_error(format!("`{field}` must be a string"))),
    }
}

/// The key and string value of each member of the object at `value`.
fn string_map<'a>(
    value: &'a Value,
    field: &'a str,
) -> Result<impl Iterator<Item = Result<(&'a str, &'a str), Error>> + 'a, Error> {
    let members = value
        .as_object()
        .ok_or_else(|| make_refuse_error(format!("`{field}` must be an object of strings")))?;
    Ok(members.iter().map(move |(key, member)| {
        member
            .as_str()
            .map(|text| (key.as_str(), text))
            .ok_or_else(|| make_refuse_error(format!("`{field}.{key}` must be a string")))
    }))
}

/// Expands `${env:NAME}` and `${userHome}` in `text`, and passes any other
/// `${...}` form through verbatim, as Cursor does. The error reads as the
/// end of a sentence about the value, and names the variable, never a
/// value.
pub(crate) fn expand(text: &str, vars: &Vars<'_>) -> Result<String, String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            out.push_str(&rest[start..]);
            return Ok(out);
        };
        let inner = &after[..end];
        if let Some(name) = inner.strip_prefix("env:") {
            let valid = !name.is_empty()
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
            if !valid {
                return Err("uses a malformed ${env:...} variable name".to_owned());
            }
            let value = (vars.env)(name)
                .ok_or_else(|| format!("uses ${{env:{name}}}, and {name} is not set"))?;
            out.push_str(&value);
        } else if inner == "userHome" {
            let home = vars
                .home
                .as_deref()
                .ok_or("uses ${userHome}, and this machine has no home directory")?;
            out.push_str(home);
        } else {
            out.push_str("${");
            out.push_str(inner);
            out.push('}');
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}
