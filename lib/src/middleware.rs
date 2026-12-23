use std::ffi::c_void;

use crate::request::HttpReq;

/* `http_mid` in http.h.crl */
#[repr(C)]
pub struct HttpMid {
    pub ctx: *mut c_void,
    pub req: *mut HttpReq,
    pub broke: bool,
}
