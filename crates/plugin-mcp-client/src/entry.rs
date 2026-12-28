//! The `mcp.json` entry a server is installed from: its shape, its
//! variables, and its headers.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;

use reqwest::header::{HeaderName, HeaderValue};
use serde_json::{Map, Value};

// These reasons reach the Host. Keep credentials, paths and caller-supplied keys out.
type Error = &'static str;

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

#[derive(Clone, Copy)]
pub(crate) enum Source<'a> {
    File(&'a Vars<'a>),
    Resolved,
}

impl Source<'_> {
    fn value(self, text: &str) -> Result<String, Error> {
        match self {
            Self::File(vars) => expand(text, vars),
            Self::Resolved => Ok(text.to_owned()),
        }
    }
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
    /// Private binding for receipts. The public catalog identity deliberately
    /// excludes credentials, but a new account must not inherit a pending job.
    pub(crate) fn task_binding(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut fields: Vec<(&str, &[u8])> = match self {
            Self::Remote(e) => e
                .headers
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_bytes()))
                .collect(),
            Self::Local(e) => e
                .env
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_bytes()))
                .collect(),
        };
        fields.sort_unstable_by_key(|(k, _)| *k);
        let mut digest = Sha256::new();
        digest.update(self.identity());
        for (name, value) in fields {
            for field in [name.as_bytes(), value] {
                digest.update((field.len() as u64).to_be_bytes());
                digest.update(field);
            }
        }
        digest.finalize().into()
    }

    /// Secret-free fingerprint covering destination, credentials, and execution policy.
    pub(crate) fn config_fingerprint(&self, policy: &crate::policy::Policy) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        digest.update(self.task_binding());
        policy.fingerprint_into(&mut digest);
        digest.finalize().into()
    }

    /// Secret-free key for caching the server's negotiated protocol era.
    pub(crate) fn era_key(&self, config_fp: &[u8; 32]) -> String {
        use sha2::{Digest, Sha256};
        use std::fmt::Write as _;
        let mut digest = Sha256::new();
        match self {
            Self::Remote(e) => {
                if let Ok(url) = reqwest::Url::parse(&e.url) {
                    digest.update(b"http-origin");
                    digest.update(url.origin().ascii_serialization().as_bytes());
                } else {
                    digest.update(b"http-url");
                    digest.update(e.url.as_bytes());
                }
                digest.update(config_fp);
            }
            Self::Local(e) => {
                digest.update(b"stdio");
                digest.update(e.command.to_string_lossy().as_bytes());
                digest.update(config_fp);
            }
        }
        let hash = digest.finalize();
        let mut out = String::with_capacity(hash.len() * 2);
        for byte in hash {
            let _ = write!(out, "{byte:02x}");
        }
        out
    }

    pub(crate) fn identity(&self) -> String {
        use sha2::{Digest, Sha256};
        use std::fmt::Write as _;
        let address = match self {
            Self::Remote(e) => serde_json::json!(["http", e.url]),
            Self::Local(e) => serde_json::json!(["stdio", e.command, e.args, e.cwd]),
        };
        let hash = Sha256::digest(address.to_string().as_bytes());
        let mut encoded = String::with_capacity(hash.len() * 2);
        for byte in hash {
            let _ = write!(encoded, "{byte:02x}");
        }
        encoded
    }
}

pub(crate) fn parse(config: &Value, source: Source<'_>) -> Result<Destination, Error> {
    let entry = config.as_object().ok_or("expected an MCP server object")?;
    match (entry.get("url"), entry.get("command")) {
        (Some(Value::String(url)), None) => {
            parse_remote(entry, url, source).map(Destination::Remote)
        }
        (None, Some(Value::String(command))) => {
            parse_local(entry, command, source).map(Destination::Local)
        }
        (Some(_), None) => Err("MCP url must be a string"),
        (None, Some(_)) => Err("MCP command must be a string"),
        _ => Err("specify exactly one of url or command"),
    }
}

fn parse_local(
    entry: &Map<String, Value>,
    program: &str,
    source: Source<'_>,
) -> Result<Local, Error> {
    let dir = entry
        .get("cwd")
        .map(|v| v.as_str().ok_or("MCP cwd must be a string"))
        .transpose()?;
    let (command, cwd) = match source {
        Source::File(vars) => resolve_program(program, dir, vars)?,
        // The Host already approved these paths. Never resolve them a second time.
        Source::Resolved => (
            PathBuf::from(program),
            PathBuf::from(dir.ok_or("resolved MCP entry requires cwd")?),
        ),
    };
    if !command.is_absolute() || !command.is_file() {
        return Err("MCP executable must be an existing absolute file");
    }
    if cfg!(windows)
        && !command
            .extension()
            .is_some_and(|v| v.eq_ignore_ascii_case("exe"))
    {
        return Err("specify an executable .exe and literal arguments");
    }
    if !cwd.is_absolute() || !cwd.is_dir() {
        return Err("MCP cwd must be an existing absolute directory");
    }
    let mut args = Vec::new();
    if let Some(values) = entry.get("args") {
        const INVALID: &str = "MCP args must be an array of strings";
        for value in values.as_array().ok_or(INVALID)? {
            args.push(source.value(value.as_str().ok_or(INVALID)?)?);
        }
    }
    let mut env = HashMap::new();
    if let Some(values) = entry.get("env") {
        const INVALID: &str = "MCP env must be an object of strings";
        for (key, value) in values.as_object().ok_or(INVALID)? {
            env.insert(key.clone(), source.value(value.as_str().ok_or(INVALID)?)?);
        }
    }
    Ok(Local {
        command,
        args,
        cwd,
        env,
    })
}

fn resolve_program(
    program: &str,
    dir: Option<&str>,
    vars: &Vars<'_>,
) -> Result<(PathBuf, PathBuf), Error> {
    let program = expand(program, vars)?;
    let cwd = match dir {
        Some(dir) => PathBuf::from(expand(dir, vars)?),
        None => std::env::current_dir().map_err(|_| "MCP process directory is unavailable")?,
    }
    .canonicalize()
    .map_err(|_| "MCP process directory does not exist")?;
    let path = PathBuf::from(&program);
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
    Ok((command, cwd))
}

fn parse_remote(
    entry: &Map<String, Value>,
    url: &str,
    source: Source<'_>,
) -> Result<RemoteEntry, Error> {
    if entry.get("type").and_then(Value::as_str) == Some("sse") {
        return Err("use Streamable HTTP instead of the legacy SSE transport");
    }
    let url = source.value(url)?;
    let scheme_ok = ["http://", "https://"].iter().any(|scheme| {
        url.get(..scheme.len())
            .is_some_and(|s| s.eq_ignore_ascii_case(scheme))
    });
    if !scheme_ok {
        return Err("MCP url must start with http:// or https://");
    }
    let parsed = reqwest::Url::parse(&url).map_err(|_| "invalid MCP URL")?;
    if !parsed.username().is_empty() || parsed.password().is_some() || parsed.fragment().is_some() {
        return Err("MCP URLs cannot have user information or fragments");
    }
    let url = parsed.to_string();
    let mut headers = HashMap::new();
    if let Some(value) = entry.get("headers") {
        const INVALID: &str = "MCP headers must be an object of strings";
        for (key, raw) in value.as_object().ok_or(INVALID)? {
            let name =
                HeaderName::from_bytes(key.as_bytes()).map_err(|_| "invalid MCP header name")?;
            if RESERVED_HEADERS.contains(&name.as_str()) || name.as_str().starts_with("mcp-param-")
            {
                return Err("MCP headers include a field reserved by the transport");
            }
            let text = source.value(raw.as_str().ok_or(INVALID)?)?;
            let mut value = HeaderValue::from_str(&text).map_err(|_| "invalid MCP header value")?;
            value.set_sensitive(true);
            if headers.insert(name, value).is_some() {
                return Err("duplicate MCP header name");
            }
        }
    }
    Ok(RemoteEntry { url, headers })
}

/// Expands `${env:NAME}` and `${userHome}` in `text`, and passes any other
/// `${...}` form through verbatim, as Cursor does.
fn expand(text: &str, vars: &Vars<'_>) -> Result<String, Error> {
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
                return Err("malformed MCP environment variable name");
            }
            let value = (vars.env)(name).ok_or("MCP environment variable is not set")?;
            out.push_str(&value);
        } else if inner == "userHome" {
            let home = vars
                .home
                .as_deref()
                .ok_or("MCP user home directory is unavailable")?;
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
