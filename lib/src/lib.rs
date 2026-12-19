
use std::{
    collections::HashMap,
    ffi::{c_char, c_void, CStr, CString},
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    ptr,
    sync::{LazyLock, Mutex},
    thread,
};

use crate::{errors::HttpError, methods::Method, middleware::HttpMid, request::HttpReq, writer::HttpWri};

mod errors;
mod methods;
mod request;
mod middleware;
mod writer;

pub type Service = extern "C" fn(*const HttpReq, *const HttpWri);
type ServiceMap = HashMap<String, Vec<Service>>;

static SERVICES: LazyLock<Mutex<ServiceMap>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[unsafe(no_mangle)]
pub extern "C" fn http_start_listener(port: u16) -> HttpError {
    match TcpListener::bind(("127.0.0.1", port)) {
        Ok(listener) => HttpError::ok(listener),
        Err(error) => HttpError::err(error.to_string()),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn http_start_handler(
    listener: *mut c_void,
) -> HttpError {
    if listener.is_null() {
        return HttpError::err("Listener is null");
    }

    let listener = unsafe {
        &*(listener as *const TcpListener)
    };

    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                thread::spawn(move || {
                    handler(stream);
                });
            }

            Err(error) => {
                eprintln!("[HTTP] Accept error: {error}");
            }
        }
    }

    HttpError {
        value: ptr::null_mut(),
        msg: ptr::null(),
        is_error: false,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn http_set_service(
    method: i32,
    route: *const c_char,
    services: *const Service,
    len: i32,
) -> bool {
    if route.is_null() || len < 0 {
        return false;
    }

    if services.is_null() && len != 0 {
        return false;
    }

    let method = match method {
        0 => Method::GET,
        1 => Method::POST,
        3 => Method::OPTIONS,
        4 => Method::HEAD,
        5 => Method::DELETE,
        6 => Method::PATCH,
        7 => Method::TRACE,
        8 => Method::PUT,
        9 => Method::CONNECT,
        10 => Method::QUERY,
        _ => Method::INVALID,
    };

    let route = unsafe {
        match CStr::from_ptr(route).to_str() {
            Ok(route) => route.to_owned(),
            Err(_) => return false,
        }
    };

    let callbacks = unsafe {
        std::slice::from_raw_parts(services, len as usize).to_vec()
    };

    let key = format!("{method:?}:{route}");

    SERVICES.lock().unwrap().insert(key, callbacks);

    true
}

fn read_request(
    stream: &mut TcpStream,
) -> Result<(String, String, Vec<u8>), String> {
    let mut reader = BufReader::new(stream);

    let mut request_line = String::new();

    reader
        .read_line(&mut request_line)
        .map_err(|e| e.to_string())?;

    let mut parts = request_line.split_whitespace();

    let method = parts
        .next()
        .ok_or("Missing HTTP method")?
        .to_owned();

    let route = parts
        .next()
        .ok_or("Missing HTTP route")?
        .to_owned();

    let mut content_length = 0usize;
    let mut chunked = false;
    let mut header_size = 0usize;

    loop {
        let mut line = String::new();

        let read = reader
            .read_line(&mut line)
            .map_err(|e| e.to_string())?;

        if read == 0 {
            return Err("Unexpected end of headers".into());
        }

        header_size += read;

        if header_size > 64 * 1024 {
            return Err("Headers too large".into());
        }

        if line == "\r\n" || line == "\n" {
            break;
        }

        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim();
            let value = value.trim();

            if name.eq_ignore_ascii_case("content-length") {
                content_length = value
                    .parse()
                    .map_err(|_| "Invalid Content-Length")?;
            }

            if name.eq_ignore_ascii_case("transfer-encoding")
                && value.to_ascii_lowercase().contains("chunked")
            {
                chunked = true;
            }
        }
    }

    if chunked {
        return Err("Chunked transfer encoding is not supported".into());
    }

    if content_length > 16 * 1024 * 1024 {
        return Err("Request body too large".into());
    }

    let mut body = vec![0u8; content_length];

    reader
        .read_exact(&mut body)
        .map_err(|e| e.to_string())?;

    Ok((method, route, body))
}

fn handler(mut stream: TcpStream) {
    let (method, route, body) = match read_request(&mut stream) {
        Ok(request) => request,
        Err(error) => {
            let _ = stream.write_all(
                b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
            );
            return;
        }
    };

    let key = format!("{method}:{route}");

    let callbacks = {
        SERVICES
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
    };

    let Some(callbacks) = callbacks else {
        let _ = stream.write_all(
            b"HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
        );

        return;
    };

    let payload = CString::new(body).unwrap_or_default();
    let req_ptr = Box::into_raw(Box::new(HttpReq { payload: payload.into_raw() }));

    let mid = HttpMid {
        stream: &mut stream as *mut TcpStream as *mut c_void,
        req: req_ptr,
        broke: false,
        break_chain: middleware::break_chain,
        set_payload: middleware::set_payload,
    };

    if let Some((last, middlewares)) = callbacks.split_last() {
        for cb in middlewares {
            let cb = unsafe {
                std::mem::transmute::<_, extern "C" fn(*const HttpMid) -> HttpReq>(*cb)
            };
            cb(&mid);

        }

        let req = unsafe { &*req_ptr };
        println!("Payload in Rust: {}", unsafe { CStr::from_ptr(req.payload) }.to_string_lossy());

        let wri = HttpWri { stream: &mut stream as *mut TcpStream as *mut c_void, send: writer::send };
        let last: extern "C" fn(*const HttpReq, *const HttpWri) = unsafe { std::mem::transmute(*last) };
        last(req, &wri);
    }

    unsafe {
        let req = Box::from_raw(req_ptr);
        drop(CString::from_raw(req.payload as *mut c_char));
    }
    let _ = stream.flush();
}
