use std::{
    ffi::{CStr, CString, c_char, c_void}, io::Write, net::TcpStream,
};

use crate::request::HttpReq;

#[repr(C)]
pub struct HttpMid {
    pub stream: *mut c_void,
    pub req: *mut HttpReq,
    pub broke: bool,

    /* Make u able to rewrite all your payload */
    pub set_payload: extern "C" fn(*mut HttpReq, *const c_char),
    /* Break the chain before reach the final service */
    pub break_chain: extern "C" fn(*mut c_void, *mut HttpMid),
}

pub extern "C" fn set_payload(req: *mut HttpReq, payload: *const c_char) {
    if req.is_null() || payload.is_null() { return; }
    let new = unsafe { CStr::from_ptr(payload) }.to_owned().into_raw();
    unsafe {
        let old = (*req).payload as *mut c_char;
        if !old.is_null() { drop(CString::from_raw(old)); }
        (*req).payload = new;
    }
}

pub extern "C" fn break_chain(stream: *mut c_void, m: *mut HttpMid) {
    if stream.is_null() || m.is_null() { return; }
    let stream = unsafe { &mut *(stream as *mut TcpStream) };
    unsafe { (*m).broke = true };
    _ = stream.flush();
}
