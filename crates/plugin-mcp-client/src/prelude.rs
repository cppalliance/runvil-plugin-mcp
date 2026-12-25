//! Each VM holds its own reference to the original tools.offer function.
use super::Routes;
use runvil_plugin_sdk::{LuaError, LuaPrelude, LuaValue, drop_userdata, sys::*};
use std::{
    ffi::c_void,
    sync::{Arc, OnceLock},
};

struct Index {
    pack: String,
    routes: Arc<OnceLock<Routes>>,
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
static TYPE: Type = Type(RvUserdataType {
    size: std::mem::size_of::<RvUserdataType>() as u32,
    user_values: 1,
    name: text("mcp"),
    methods: [RvMethod {
        name: text("offer"),
        call: offer,
    }]
    .as_ptr(),
    method_count: 1,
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
    let offer = lua.get_field(lua.get_field(env, "tools")?, "offer")?;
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
    lua.set_user_value(object, &TYPE.0, 0, offer)?;
    lua.set_field(env, "mcp", object)
}

/// # Safety
/// The VM verifies the receiver against TYPE and lends arguments for this callback.
unsafe extern "C" fn offer(
    cx: RvCx,
    api: *const RvLua,
    data: *mut c_void,
    args: *const RvValue,
    n: usize,
) -> RvStatus {
    let result = std::panic::catch_unwind(|| {
        // SAFETY: the VM keeps this callback, its receiver and its arguments live.
        let (lua, index, raw) = unsafe {
            (
                LuaPrelude::from_raw(cx, api),
                &*data.cast::<Index>(),
                std::slice::from_raw_parts(args, n),
            )
        };
        let values: Vec<_> = raw.iter().copied().map(LuaValue::from_raw).collect();
        lua.finish(select(&lua, index, &values))
    });
    result.unwrap_or(RV_ERR_MISUSE)
}

fn select<'a>(lua: &LuaPrelude<'a>, index: &Index, args: &[LuaValue<'a>]) -> Result<(), LuaError> {
    if !(2..=3).contains(&args.len()) {
        return Err(LuaError::new("expected mcp:offer(server [, tool])"));
    }
    let namespace = lua.string_str(args[1])?;
    let name = args.get(2).map(|arg| lua.string_str(*arg)).transpose()?;
    let ids: Vec<_> = index
        .routes
        .get()
        .into_iter()
        .flat_map(|r| r.iter())
        .filter(|(_, r)| r.namespace == namespace && name.as_ref().is_none_or(|n| *n == r.name))
        .map(|(id, _)| format!("{}/{id}", index.pack))
        .collect();
    if ids.is_empty() {
        return Err(LuaError::new(
            "unknown or unavailable MCP namespace or tool",
        ));
    }
    let offer = lua.user_value(args[0], &TYPE.0, 0)?;
    let tools = lua.from_json("mcp:offer", &serde_json::json!(ids).to_string())?;
    lua.call(offer, &[tools], 0)?;
    Ok(())
}
