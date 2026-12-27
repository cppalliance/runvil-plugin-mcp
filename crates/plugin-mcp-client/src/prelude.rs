//! Resolve original MCP names against the run's frozen, permitted tools.
use std::collections::BTreeSet;
use std::ffi::c_void;
use std::sync::{Arc, OnceLock};

use runvil_plugin_sdk::sys::{
    RV_ERR_MISUSE, RvCx, RvLua, RvMethod, RvStatus, RvStr, RvUserdataType, RvValue,
};
use runvil_plugin_sdk::{LuaError, LuaKind, LuaPrelude, LuaValue, drop_userdata};

use crate::catalog::{Routes, RunCatalog};

struct Index {
    pack: String,
    snapshot: Arc<OnceLock<RunCatalog>>,
}

impl Index {
    fn catalog(&self) -> Result<&RunCatalog, LuaError> {
        self.snapshot
            .get()
            .ok_or_else(|| LuaError::new("MCP catalog is not ready"))
    }

    fn routes(&self) -> Result<&Routes, LuaError> {
        Ok(&self.catalog()?.routes)
    }

    fn tool_id(&self, server: &str, name: &str) -> Result<Option<String>, LuaError> {
        Ok(self
            .catalog()?
            .lookup(server, name)
            .map(|route| format!("{}/{}", self.pack, route.tool.name)))
    }
}

struct Type(RvUserdataType);
// SAFETY: all pointers in this immutable descriptor refer to static data.
unsafe impl Sync for Type {}
const fn text(s: &'static str) -> RvStr {
    RvStr {
        ptr: s.as_ptr().cast(),
        len: s.len(),
    }
}
// The VM supplies the receiver and arguments for each userdata method.
macro_rules! method {
    ($handler:ident) => {{
        unsafe extern "C" fn invoke(
            cx: RvCx,
            api: *const RvLua,
            data: *mut c_void,
            args: *const RvValue,
            n: usize,
        ) -> RvStatus {
            std::panic::catch_unwind(|| {
                // SAFETY: the VM verifies TYPE and lends these values for the callback.
                let (lua, index, raw) = unsafe {
                    (
                        LuaPrelude::from_raw(cx, api),
                        &*data.cast::<Index>(),
                        std::slice::from_raw_parts(args, n),
                    )
                };
                let values: Vec<_> = raw.iter().copied().map(LuaValue::from_raw).collect();
                lua.finish($handler(&lua, index, &values))
            })
            .unwrap_or(RV_ERR_MISUSE)
        }
        RvMethod {
            name: text(stringify!($handler)),
            call: invoke,
        }
    }};
}

const METHODS: &[RvMethod] = &[
    method!(describe),
    method!(offer),
    method!(offer_dynamic),
    method!(tool),
    method!(server),
    method!(servers),
    method!(tools),
];
const OFFER: u32 = 0;
const GET: u32 = 1;
const OFFER_DYNAMIC: u32 = 2;

static TYPE: Type = Type(RvUserdataType {
    size: std::mem::size_of::<RvUserdataType>() as u32,
    user_values: 3,
    name: text("mcp"),
    methods: METHODS.as_ptr(),
    method_count: METHODS.len(),
    index: None,
    newindex: None,
    eq: None,
    lt: None,
    le: None,
    tostring: None,
    len: None,
    call: None,
    drop_fn: Some(drop_userdata::<Index>),
});

pub(crate) fn install<'a>(
    lua: &LuaPrelude<'a>,
    env: LuaValue<'a>,
    id: &str,
    snapshot: Arc<OnceLock<RunCatalog>>,
) -> Result<(), LuaError> {
    let tools = lua.get_field(env, "tools")?;
    // SAFETY: TYPE owns a boxed Index and its matching destructor.
    let object = unsafe {
        lua.new_userdata(
            &TYPE.0,
            Index {
                pack: id.to_owned(),
                snapshot,
            },
        )?
    };
    lua.set_user_value(object, &TYPE.0, OFFER, lua.get_field(tools, "offer")?)?;
    lua.set_user_value(object, &TYPE.0, GET, lua.get_field(tools, "get")?)?;
    lua.set_user_value(
        object,
        &TYPE.0,
        OFFER_DYNAMIC,
        lua.get_field(tools, "offer_dynamic")?,
    )?;
    lua.set_field(env, "mcp", object)
}

fn server<'a>(lua: &LuaPrelude<'a>, index: &Index, args: &[LuaValue<'a>]) -> Result<(), LuaError> {
    let [_, namespace] = args else {
        return Err(LuaError::new("expected mcp:server(name)"));
    };
    let name = lua.string_str(*namespace)?;
    let Some(profile) = index.catalog()?.profiles.get(&name) else {
        return lua.return_values(&[LuaValue::nil()]);
    };
    lua.return_values(&[lua.from_json("mcp:server", &serde_json::json!(profile).to_string())?])
}

fn servers<'a>(lua: &LuaPrelude<'a>, index: &Index, args: &[LuaValue<'a>]) -> Result<(), LuaError> {
    if args.len() != 1 {
        return Err(LuaError::new("expected mcp:servers()"));
    }
    let catalog = index.catalog()?;
    // Include route-only journals as well as peers that publish zero tools.
    let names: BTreeSet<_> = catalog
        .profiles
        .keys()
        .chain(catalog.routes.values().map(|r| &r.namespace))
        .collect();
    lua.return_values(&[lua.from_json("mcp:servers", &serde_json::json!(names).to_string())?])
}

fn tools<'a>(lua: &LuaPrelude<'a>, index: &Index, args: &[LuaValue<'a>]) -> Result<(), LuaError> {
    let [_, server] = args else {
        return Err(LuaError::new("expected mcp:tools(server)"));
    };
    let server = lua.string_str(*server)?;
    let mut names: Vec<_> = index
        .routes()?
        .values()
        .filter(|r| r.namespace == server)
        .map(|r| &r.name)
        .collect();
    names.sort_unstable();
    lua.return_values(&[lua.from_json("mcp:tools", &serde_json::json!(names).to_string())?])
}

fn tool<'a>(lua: &LuaPrelude<'a>, index: &Index, args: &[LuaValue<'a>]) -> Result<(), LuaError> {
    let [receiver, server, name] = args else {
        return Err(LuaError::new("expected mcp:tool(server, tool)"));
    };
    let Some(id) = index.tool_id(&lua.string_str(*server)?, &lua.string_str(*name)?)? else {
        return lua.return_values(&[LuaValue::nil()]);
    };
    let get = lua.user_value(*receiver, &TYPE.0, GET)?;
    lua.return_values(&lua.call(get, &[lua.new_string(id)?], 1)?)
}

fn describe<'a>(
    lua: &LuaPrelude<'a>,
    index: &Index,
    args: &[LuaValue<'a>],
) -> Result<(), LuaError> {
    let [_, server, name] = args else {
        return Err(LuaError::new("expected mcp:describe(server, tool)"));
    };
    let Some(route) = index
        .catalog()?
        .lookup(&lua.string_str(*server)?, &lua.string_str(*name)?)
    else {
        return lua.return_values(&[LuaValue::nil()]);
    };
    let tool = &route.tool;
    let mut info = serde_json::json!({
        "server": route.namespace,
        "name": route.name,
        "id": format!("{}/{}", index.pack, tool.name),
        "title": tool.title,
        "description": tool.description,
        "input_schema": tool.input_schema,
        "output_schema": tool.output_schema,
        "read_only": tool.read_only_hint,
        "destructive": tool.destructive_hint,
        "idempotent": tool.idempotent_hint,
        "open_world": tool.open_world_hint,
    });
    // A missing hint is distinct from false. Preserve nulls inside schemas.
    if let serde_json::Value::Object(fields) = &mut info {
        fields.retain(|_, value| !value.is_null());
    }
    lua.return_values(&[lua.from_json("mcp:describe", &info.to_string())?])
}

fn offer<'a>(lua: &LuaPrelude<'a>, index: &Index, args: &[LuaValue<'a>]) -> Result<(), LuaError> {
    select(lua, index, args, OFFER, "mcp:offer")
}

fn offer_dynamic<'a>(
    lua: &LuaPrelude<'a>,
    index: &Index,
    args: &[LuaValue<'a>],
) -> Result<(), LuaError> {
    select(lua, index, args, OFFER_DYNAMIC, "mcp:offer_dynamic")
}

fn select<'a>(
    lua: &LuaPrelude<'a>,
    index: &Index,
    args: &[LuaValue<'a>],
    slot: u32,
    who: &str,
) -> Result<(), LuaError> {
    if !(2..=3).contains(&args.len()) {
        return Err(LuaError::new(format!(
            "expected {who}(server [, name or list])"
        )));
    }
    let namespace = lua.string_str(args[1])?;
    let unknown = || LuaError::new("unknown or unavailable MCP namespace or tool");
    let resolve = |name: &str| index.tool_id(&namespace, name)?.ok_or_else(unknown);
    // Resolve the whole selection before changing the section's offers.
    let ids: Vec<String> = match args.get(2) {
        None => index
            .routes()?
            .iter()
            .filter(|(_, r)| r.namespace == namespace)
            .map(|(id, _)| format!("{}/{id}", index.pack))
            .collect(),
        Some(arg) if arg.kind() == LuaKind::Table => {
            let encoded = lua.string_bytes(lua.to_json(who, *arg)?)?;
            let names: Vec<String> = serde_json::from_slice(&encoded)
                .map_err(|_| LuaError::new(format!("{who} expects a list of tool names")))?;
            names
                .iter()
                .map(|name| resolve(name))
                .collect::<Result<_, _>>()?
        }
        Some(arg) => vec![resolve(&lua.string_str(*arg)?)?],
    };
    // A whole-server offer may legitimately select zero tools. An explicit
    // empty selection or an unknown server still signals an authoring error.
    if ids.is_empty() && (args.len() != 2 || !index.catalog()?.profiles.contains_key(&namespace)) {
        return Err(unknown());
    }
    let target = lua.from_json(who, &serde_json::json!(ids).to_string())?;
    let offer = lua.user_value(args[0], &TYPE.0, slot)?;
    lua.call(offer, &[target], 0)?;
    Ok(())
}
