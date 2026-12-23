//! The core of carla-http: what `http.h.crl` and `websocket.h.crl` declare with `extern`.
//!
//! In the ABI of Carla, `int` has the size of the machine word and a tuple of more than one
//! member goes by pointer; one bigger than 16 bytes is returned like in C.

use std::{
    ffi::{CStr, c_char, c_void},
    ptr,
    sync::Arc,
};

use crate::{
    errors::HttpError,
    exchange::{Chunk, Exchange, Service, Services, Upload},
    files::Folder,
    format::CarlaString,
    methods::Method,
    pace::Pace,
    router::Target,
    server::Server,
    tls::Identity,
    websocket::{WsHandlers, WsRoute},
};

mod errors;
mod exchange;
mod files;
mod form;
mod format;
mod methods;
mod middleware;
mod pace;
mod reply;
mod request;
mod router;
mod server;
#[cfg(test)]
mod tests;
mod tls;
mod websocket;
mod writer;

unsafe fn text<'a>(text: *const c_char) -> Option<&'a str> {
    if text.is_null() { return None; }
    unsafe { CStr::from_ptr(text) }.to_str().ok()
}

unsafe fn slice<'a>(data: *const u8, size: i64) -> Option<&'a [u8]> {
    if size == 0 { return Some(&[]); }
    if data.is_null() || size < 0 { return None; }
    Some(unsafe { std::slice::from_raw_parts(data, size as usize) })
}

unsafe fn server<'a>(handle: *mut c_void) -> Option<&'a Arc<Server>> {
    unsafe { (handle as *const Arc<Server>).as_ref() }
}

// ── Server ───────────────────────────────────────────────────────────────────────────────

/// Listens, without accepting anybody until `http_start_handler`. With `secure`, it is
/// HTTP/3 + HTTP/2; an empty `cert` and `key` make a certificate for development.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_start_listener(
    host: *const c_char,
    port: u16,
    secure: i32,
    cert: *const c_char,
    key: *const c_char,
) -> HttpError {
    let Some(host) = (unsafe { text(host) }) else { return HttpError::err("Invalid host") };
    let identity = if secure == 0 { Ok(None) } else {
        match unsafe { (text(cert).unwrap_or(""), text(key).unwrap_or("")) } {
            ("", "") => Identity::self_signed().map(Some),
            ("", _) | (_, "") => Err("The certificate and the private key go together".to_owned()),
            (cert, key) => Identity::load(cert, key).map(Some),
        }
    };

    match identity.and_then(|identity| Server::open(host, port, identity)) {
        Ok(server) => HttpError::ok(server),
        Err(error) => HttpError::err(error),
    }
}

/// Serves until `http_stop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_start_handler(handle: *mut c_void) -> HttpError {
    let Some(server) = (unsafe { server(handle) }) else {
        return HttpError::err("Listener is null");
    };
    match server.run() {
        Ok(()) => HttpError { value: ptr::null_mut(), msg: ptr::null(), is_error: false },
        Err(error) => HttpError::err(error),
    }
}

/// It can be called by a service: its response is still sent.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_stop(handle: *mut c_void) {
    if let Some(server) = unsafe { server(handle) } { server.stop(); }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_port(handle: *mut c_void) -> i64 {
    unsafe { server(handle) }.map_or(0, |server| server.addr.port() as i64)
}

unsafe fn set_service(
    handle: *mut c_void,
    method: i64,
    route: *const c_char,
    services: *const Service,
    len: i64,
    streaming: bool,
    fast: bool,
) -> i64 {
    let (Some(server), Some(method), Some(route)) =
        (unsafe { (server(handle), Method::from_abi(method), text(route)) })
    else { return 0 };
    if services.is_null() || len <= 0 { return 0; }

    let services: Vec<usize> = unsafe { std::slice::from_raw_parts(services, len as usize) }
        .iter().map(|service| *service as usize).collect();
    if services.contains(&0) { return 0; }

    server.add_route(method, route, Target {
        services: Services::new(services), streaming, fast, pace: Box::leak(Box::new(Pace::new())),
    }) as i64
}

/// The last of the services answers; the ones before it are middlewares. They may wait: a thread
/// is given to who needs it (see `pace`).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_set_service(
    handle: *mut c_void, method: i64, route: *const c_char, services: *const Service, len: i64,
) -> i64 {
    unsafe { set_service(handle, method, route, services, len, false, false) }
}

/// The same, but the body isn't read before: they do it, with `http_req_read`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_set_stream_service(
    handle: *mut c_void, method: i64, route: *const c_char, services: *const Service, len: i64,
) -> i64 {
    unsafe { set_service(handle, method, route, services, len, true, false) }
}

/// The same as `http_set_service`, for services that never wait for anything: they run in the
/// thread of the connections, which stops while they do.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_set_fast_service(
    handle: *mut c_void, method: i64, route: *const c_char, services: *const Service, len: i64,
) -> i64 {
    unsafe { set_service(handle, method, route, services, len, false, true) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_set_folder(
    handle: *mut c_void, prefix: *const c_char, folder: *const c_char,
) -> i64 {
    let (Some(server), Some(prefix), Some(folder)) =
        (unsafe { (server(handle), text(prefix), text(folder)) })
    else { return 0 };
    let Some(folder) = Folder::new(folder) else { return 0 };
    server.add_folder(prefix, folder);
    1
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_set_max_body(handle: *mut c_void, size: i64) -> i64 {
    let (Some(server), Ok(size)) = (unsafe { server(handle) }, usize::try_from(size))
    else { return 0 };
    server.set_max_body(size);
    1
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_set_websocket(
    handle: *mut c_void,
    route: *const c_char,
    handlers: *const WsHandlers,
) -> i64 {
    let (Some(server), Some(route), Some(handlers)) =
        (unsafe { (server(handle), text(route), handlers.as_ref()) })
    else { return 0 };
    server.add_websocket(route, unsafe { WsRoute::new(handlers) });
    1
}

// ── Request and response ─────────────────────────────────────────────────────────────────

/// Null when the request doesn't have it. Valid until the service returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_req_header(ctx: *mut c_void, name: *const c_char) -> *const c_char {
    unsafe { Exchange::from_ctx(ctx) }.map_or(ptr::null(), |exchange| exchange.request_header(name))
}

/* A function that gives a text of the request by its name, or null */
macro_rules! getters { ($($name:ident => $method:ident),*) => { $(
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn $name(ctx: *mut c_void, name: *const c_char) -> *const c_char {
        match unsafe { (Exchange::from_ctx(ctx), text(name)) } {
            (Some(exchange), Some(name)) => exchange.$method(name),
            _ => ptr::null(),
        }
    }
)* } }

getters! {
    http_req_param => param,
    http_req_query => query,
    http_req_cookie => cookie,
    http_req_form => form,
    http_req_json => json
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_req_json_int(ctx: *mut c_void, path: *const c_char, fallback: i64) -> i64 {
    match unsafe { (Exchange::from_ctx(ctx), text(path)) } {
        (Some(exchange), Some(path)) => exchange.json_int(path).unwrap_or(fallback),
        _ => fallback,
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_req_json_valid(ctx: *mut c_void) -> i64 {
    unsafe { Exchange::from_ctx(ctx) }.is_some_and(|exchange| exchange.json_valid()) as i64
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_req_upload(ctx: *mut c_void, name: *const c_char) -> Upload {
    match unsafe { (Exchange::from_ctx(ctx), text(name)) } {
        (Some(exchange), Some(name)) => exchange.upload(name),
        _ => Upload { filename: ptr::null(), content_type: ptr::null(), data: ptr::null(), size: 0 },
    }
}

/// Writes an upload to a file, or the whole body when `name` is null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_req_save(
    ctx: *mut c_void, name: *const c_char, path: *const c_char,
) -> i64 {
    match unsafe { (Exchange::from_ctx(ctx), text(path)) } {
        (Some(exchange), Some(path)) => exchange.save(unsafe { text(name) }, path) as i64,
        _ => 0,
    }
}

/// Valid until the next one.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_req_read(ctx: *mut c_void) -> Chunk {
    match unsafe { Exchange::from_ctx(ctx) } {
        Some(exchange) => exchange.read(),
        None => Chunk { data: ptr::null(), size: 0, state: -1 },
    }
}

/// A number written in a text, or `fallback`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_text_int(value: *const c_char, fallback: i64) -> i64 {
    unsafe { text(value) }.and_then(|value| value.trim().parse().ok()).unwrap_or(fallback)
}

#[unsafe(no_mangle)]
pub extern "C" fn http_sleep(milliseconds: i64) {
    pace::can_block();
    std::thread::sleep(std::time::Duration::from_millis(milliseconds.max(0) as u64));
}

/// The rest of the chain doesn't run: the response is what was answered until here.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_mid_break(ctx: *mut c_void) {
    if let Some(exchange) = unsafe { Exchange::from_ctx(ctx) } { exchange.broke = true; }
}

/// Changes the payload that the rest of the chain receives.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_req_payload(ctx: *mut c_void, data: *const u8, size: i64) -> i64 {
    let (Some(exchange), Some(data)) = (unsafe { (Exchange::from_ctx(ctx), slice(data, size)) })
    else { return 0 };
    // `data` may be a piece of the payload that is replaced
    exchange.set_payload(data.to_vec());
    1
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_res_status(ctx: *mut c_void, code: i64) -> i64 {
    unsafe { Exchange::from_ctx(ctx) }.is_some_and(|exchange| exchange.set_status(code)) as i64
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_res_header(
    ctx: *mut c_void,
    name: *const c_char,
    value: *const c_char,
) -> i64 {
    if name.is_null() || value.is_null() { return 0; }
    let (name, value) = unsafe { (CStr::from_ptr(name), CStr::from_ptr(value)) };
    unsafe { Exchange::from_ctx(ctx) }
        .is_some_and(|exchange| exchange.add_header(name.to_bytes(), value.to_bytes())) as i64
}

/// Appends to the body. `content_type` may be null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_res_write(
    ctx: *mut c_void,
    content_type: *const c_char,
    data: *const u8,
    size: i64,
) -> i64 {
    let (Some(exchange), Some(data)) = (unsafe { (Exchange::from_ctx(ctx), slice(data, size)) })
    else { return 0 };
    exchange.write(unsafe { text(content_type) }, data) as i64
}

/// Appends to the body a text made as `printf` does, from the parts of a `[]dyn`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_res_format(
    ctx: *mut c_void, content_type: *const c_char, format: *const c_char,
    count: u64, types: *const CarlaString, values: *const u8,
) -> i64 {
    let Some(exchange) = (unsafe { Exchange::from_ctx(ctx) }) else { return 0 };
    if format.is_null() || (count > 0 && (types.is_null() || values.is_null())) { return 0; }
    unsafe {
        let format = CStr::from_ptr(format).to_bytes();
        exchange.write_format(text(content_type), format, count as usize, types, values) as i64
    }
}

/// Sends it to the client now. 0 when the client isn't there anymore.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_res_send(ctx: *mut c_void, data: *const u8, size: i64) -> i64 {
    match unsafe { (Exchange::from_ctx(ctx), slice(data, size)) } {
        (Some(exchange), Some(data)) => exchange.send_now(data) as i64,
        _ => 0,
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_res_event(
    ctx: *mut c_void, name: *const c_char, data: *const u8, size: i64,
) -> i64 {
    let (Some(exchange), Some(data)) = (unsafe { (Exchange::from_ctx(ctx), slice(data, size)) })
    else { return 0 };
    exchange.event(unsafe { text(name) }.unwrap_or(""), &String::from_utf8_lossy(data)) as i64
}

/// `save_as` is null to show it, or the name to download it with.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_res_file(
    ctx: *mut c_void, path: *const c_char, save_as: *const c_char,
) -> i64 {
    match unsafe { (Exchange::from_ctx(ctx), text(path)) } {
        (Some(exchange), Some(path)) => exchange.send_file(path, unsafe { text(save_as) }) as i64,
        _ => 0,
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_res_cookie(
    ctx: *mut c_void, name: *const c_char, value: *const c_char, max_age: i64,
) -> i64 {
    match unsafe { (Exchange::from_ctx(ctx), text(name), text(value)) } {
        (Some(exchange), Some(name), Some(value)) => exchange.set_cookie(name, value, max_age) as i64,
        _ => 0,
    }
}

// ── WebSocket ────────────────────────────────────────────────────────────────────────────

#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_ws_send(id: u64, data: *const u8, size: i64, binary: i32) -> i64 {
    unsafe { slice(data, size) }
        .is_some_and(|data| websocket::send(id, data, binary != 0)) as i64
}

/// Gives how many clients it was sent to. `except` 0 means nobody is left out.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn http_ws_broadcast(
    room: u64,
    except: u64,
    data: *const u8,
    size: i64,
    binary: i32,
) -> i64 {
    unsafe { slice(data, size) }
        .map_or(0, |data| websocket::broadcast(room, except, data, binary != 0) as i64)
}

#[unsafe(no_mangle)]
pub extern "C" fn http_ws_close(id: u64, code: i64) -> i64 {
    u16::try_from(code).is_ok_and(|code| websocket::close(id, code)) as i64
}

/// A header of the handshake. Null when it isn't there; valid until `on_close` returns.
#[unsafe(no_mangle)]
pub extern "C" fn http_ws_header(id: u64, name: *const c_char) -> *const c_char {
    websocket::header(id, name)
}
