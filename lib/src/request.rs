use std::{ffi::{c_char}};

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct HttpReq {
    pub payload: *const c_char,
}
