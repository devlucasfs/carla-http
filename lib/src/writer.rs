use std::ffi::c_void;

use crate::request::HttpReq;

/* `http_wri` in http.h.crl. The response is sent when the service returns, in the version of
   HTTP that the client speaks. It has two members because Carla passes a tuple of only one by
   value, and not by pointer. */
#[repr(C)]
pub struct HttpWri {
    pub ctx: *mut c_void,
    pub req: *const HttpReq,
}
