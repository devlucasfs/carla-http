use std::ffi::{c_char, c_void};

/* `http_req` in http.h.crl. Everything it points to lives until the chain of services ends. */
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct HttpReq {
    /* NUL-terminated; `payload_size` is the real size of a body with NULs in it */
    pub payload: *const c_char,
    pub payload_size: usize,
    pub method: *const c_char,
    pub path: *const c_char,
    /* Without the `?`; empty when there is none */
    pub query: *const c_char,
    /* "HTTP/3", "HTTP/2" or "HTTP/1.1" */
    pub version: *const c_char,
    /* The Exchange */
    pub ctx: *mut c_void,
}
