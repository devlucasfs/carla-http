use std::{ffi::{CString, c_char, c_void}, ptr};

#[repr(C)]
pub struct HttpError {
    pub value: *mut c_void,
    pub msg: *const c_char,
    pub is_error: bool,
}

impl HttpError {
    pub fn ok<T>(value: T) -> Self {
        Self {
            value: Box::into_raw(Box::new(value)) as *mut c_void,
            msg: ptr::null(),
            is_error: false,
        }
    }

    pub fn err(message: impl Into<String>) -> Self {
        let message = CString::new(message.into())
            .unwrap_or_else(|_| CString::new("Unknown error").unwrap());

        Self {
            value: ptr::null_mut(),
            msg: message.into_raw(),
            is_error: true,
        }
    }
}
