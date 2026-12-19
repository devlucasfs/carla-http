use std::{ffi::{CStr, c_char, c_void}, io::Write, net::TcpStream};

#[repr(C)]
pub struct HttpWri {
    pub stream: *mut c_void,
    /* Send a fragment of code to the stream */
    pub send: extern "C" fn(*mut c_void, *const c_char),
}

pub extern "C" fn send(stream: *mut c_void, payload: *const c_char) {
    if stream.is_null() || payload.is_null() { return; }
    let stream = unsafe { &mut *(stream as *mut TcpStream) };

    let payload = unsafe {CStr::from_ptr(payload)};

    if let Err(error) = stream.write_all(payload.to_bytes()) {
        eprintln!("[HTTP] Write error: {error}");
    }
}
