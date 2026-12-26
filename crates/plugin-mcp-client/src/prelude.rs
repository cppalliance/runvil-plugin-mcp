//! Resolve original MCP names against the run's frozen, permitted tools.
use super::{Routes, local_name};
use runvil_plugin_sdk::{LuaError, LuaPrelude, LuaValue, drop_userdata, sys::*};
use std::{
    collections::BTreeSet,
    ffi::c_void,
    sync::{Arc, OnceLock},
};

struct Index {
    pack: String,
    routes: Arc<OnceLock<Routes>>,
}

impl Index {
    fn routes(&self) -> Result<&Routes, LuaError> {
        self.routes
            .get()
            .ok_or_else(|| LuaError::new("MCP catalog is not ready"))
    }

    fn tool_id(&self, server: &str, name: &str) -> Result<Option<String>, LuaError> {
        let key = local_name(server, name);
        Ok(self
            .routes()?
            .get(&key)
            .filter(|route| route.namespace == server && route.name == name)
            .map(|_| format!("{}/{key}", self.pack)))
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
    method!(offer),
    method!(tool),
    method!(servers),
    method!(tools),
];
const OFFER: u32 = 0;
const GET: u32 = 1;

static TYPE: Type = Type(RvUserdataType {
    size: std::mem::size_of::<RvUserdataType>() as u32,
    user_values: 2,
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

pub(super) fn install<'a>(
    lua: &LuaPrelude<'a>,
    env: LuaValue<'a>,
    id: &str,
    routes: Arc<OnceLock<Routes>>,
) -> Result<(), LuaError> {
    let tools = lua.get_field(env, "tools")?;
    // SAFETY: TYPE owns a boxed Index and its matching destructor.
    let object = unsafe {
        lua.new_userdata(
            &TYPE.0,
            Index {
                pack: id.to_owned(),
                routes,
            },
        )?
    };
    lua.set_user_value(object, &TYPE.0, OFFER, lua.get_field(tools, "offer")?)?;
    lua.set_user_value(object, &TYPE.0, GET, lua.get_field(tools, "get")?)?;
    lua.set_field(env, "mcp", object)
}

fn servers<'a>(lua: &LuaPrelude<'a>, index: &Index, args: &[LuaValue<'a>]) -> Result<(), LuaError> {
    if args.len() != 1 {
        return Err(LuaError::new("expected mcp:servers()"));
    }
    let names: BTreeSet<_> = index.routes()?.values().map(|r| &r.namespace).collect();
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

fn offer<'a>(lua: &LuaPrelude<'a>, index: &Index, args: &[LuaValue<'a>]) -> Result<(), LuaError> {
    if !(2..=3).contains(&args.len()) {
        return Err(LuaError::new("expected mcp:offer(server [, tool])"));
    }
    let namespace = lua.string_str(args[1])?;
    let unknown = || LuaError::new("unknown or unavailable MCP namespace or tool");
    let target = if let Some(arg) = args.get(2) {
        let id = index
            .tool_id(&namespace, &lua.string_str(*arg)?)?
            .ok_or_else(unknown)?;
        lua.new_string(id)?
    } else {
        let ids: Vec<_> = index
            .routes()?
            .iter()
            .filter(|(_, r)| r.namespace == namespace)
            .map(|(id, _)| format!("{}/{id}", index.pack))
            .collect();
        if ids.is_empty() {
            return Err(unknown());
        }
        lua.from_json("mcp:offer", &serde_json::json!(ids).to_string())?
    };
    let offer = lua.user_value(args[0], &TYPE.0, OFFER)?;
    lua.call(offer, &[target], 0)?;
    Ok(())
}
