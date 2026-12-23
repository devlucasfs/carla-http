//! One request and the response being built for it. It is what the opaque `ctx` pointer of
//! the Carla side points to, and it doesn't know which version of HTTP is under it.

use std::{
    ffi::{CStr, CString, c_char, c_void},
    mem::ManuallyDrop,
    path::Path,
    ptr,
    sync::{Arc, atomic::{AtomicBool, Ordering}},
    time::{Duration, Instant},
};

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Response, StatusCode, Version, header};

use tokio::sync::{mpsc, oneshot};

use crate::{
    files::{self, Opened},
    form::{self, Field, Value},
    format::{self, CarlaString},
    middleware::HttpMid,
    pace::{can_block, waking},
    reply::Reply,
    request::HttpReq,
    router::Params,
    writer::HttpWri,
};

/* A service or a middleware: the last one of a route gets (http_req*, http_wri*), the
   others get (http_mid*). */
pub type Service = *const c_void;

#[derive(Clone, Copy)]
pub struct Services(pub &'static [usize]);

impl Services {
    pub fn new(services: Vec<usize>) -> Self { Self(services.leak()) }
}

/* Pieces waiting for a slow client, and for how long it may not take any */
const QUEUE: usize = 16;
const STALLED: Duration = Duration::from_secs(30);

/* What a transport knows about a request */
pub struct Incoming {
    pub method: http::Method,
    pub uri: http::Uri,
    pub version: Version,
    pub headers: HeaderMap,
    pub body: Body,
    pub params: Params,
    pub secure: bool,
}

pub enum Body {
    Whole(Vec<u8>),
    /* `None` is the end. A channel that closes without it is a body that was cut. */
    Pieces(mpsc::Receiver<Option<Bytes>>),
}

/* `http_chunk` in http.h.crl. `state`: 1 for a piece, 0 at the end, -1 when it was cut */
#[repr(C)]
pub struct Chunk {
    pub data: *const c_char,
    pub size: usize,
    pub state: i64,
}

/* `http_upload` in http.h.crl */
#[repr(C)]
pub struct Upload {
    pub filename: *const c_char,
    pub content_type: *const c_char,
    pub data: *const u8,
    pub size: usize,
}

/* Strings that Carla got a pointer to: they can't move or be freed before the owner. */
#[derive(Default)]
pub struct Loans(Vec<CString>);

impl Loans {
    pub fn header(&mut self, headers: &HeaderMap, name: *const c_char) -> *const c_char {
        if name.is_null() { return ptr::null(); }
        let Ok(name) = unsafe { CStr::from_ptr(name) }.to_str() else { return ptr::null() };
        headers.get(name).map_or(ptr::null(), |value| self.lend(value.as_bytes()))
    }

    /// Null when there is a NUL in it, as Carla would see only a part.
    pub fn lend(&mut self, value: &[u8]) -> *const c_char {
        if let Some(known) = self.0.iter().find(|known| known.to_bytes() == value) { return known.as_ptr(); }
        let Ok(value) = CString::new(value) else { return ptr::null() };
        self.0.push(value);
        self.0[self.0.len() - 1].as_ptr()
    }
}

pub struct Exchange {
    view: HttpReq,
    method: http::Method,
    uri: http::Uri,
    /* With a NUL after it */
    payload: Vec<u8>,
    /* The ones that a middleware replaced: someone may have a pointer to them */
    retired: Vec<Vec<u8>>,
    pieces: Option<mpsc::Receiver<Option<Bytes>>>,
    piece: Vec<u8>,
    headers: HeaderMap,
    params: Params,
    secure: bool,
    fields: Option<Vec<Field>>,
    json: Option<Option<serde_json::Value>>,
    loans: Loans,
    pub broke: bool,

    status: Option<StatusCode>,
    out_headers: HeaderMap,
    out: Vec<u8>,
    file: Option<Opened>,
    /* Until the response starts */
    answer: Option<Answer>,
    /* The response of who waits for `run` */
    ready: Option<Response<Reply>>,
    stream: Option<Stream>,
}

struct Stream {
    pieces: mpsc::Sender<Bytes>,
    failed: Arc<AtomicBool>,
}

/* To whom the response goes: to another task, or to who is waiting for `run` */
type Answer = Option<oneshot::Sender<Response<Reply>>>;

impl Exchange {
    /// # Safety
    /// `ctx` is null, or the pointer that `run` gave to the service that is running.
    pub unsafe fn from_ctx<'a>(ctx: *mut c_void) -> Option<&'a mut Self> {
        unsafe { (ctx as *mut Self).as_mut() }
    }

    /// Runs the middlewares and then the service. It blocks for as long as they do, but
    /// `answer` gets the response before the end when they write it little by little. Without
    /// it, the response is what this gives.
    pub fn run(services: Services, request: Incoming, answer: Answer) -> Option<Response<Reply>> {
        // All of them in one piece, each with its NUL. There can't be one inside.
        let (method, path) = (request.method.as_str(), request.uri.path());
        let query = request.uri.query().unwrap_or("");
        let mut texts = Vec::with_capacity(method.len() + path.len() + query.len() + 3);
        for text in [method, path, query] {
            texts.extend_from_slice(text.as_bytes());
            texts.push(0);
        }
        let at = |start: usize| texts[start..].as_ptr() as *const c_char;
        let (method, path, query) = (at(0), at(method.len() + 1), at(method.len() + path.len() + 2));
        let version = match request.version {
            Version::HTTP_3 => c"HTTP/3",
            Version::HTTP_2 => c"HTTP/2",
            Version::HTTP_10 => c"HTTP/1.0",
            _ => c"HTTP/1.1",
        };

        let mut place = ManuallyDrop::new(Exchange {
            view: HttpReq {
                payload: ptr::null(),
                payload_size: 0,
                method,
                path,
                query,
                version: version.as_ptr(),
                ctx: ptr::null_mut(),
            },
            method: request.method,
            uri: request.uri,
            payload: Vec::new(),
            retired: Vec::new(),
            pieces: None,
            piece: Vec::new(),
            headers: request.headers,
            params: request.params,
            secure: request.secure,
            fields: None,
            json: None,
            loans: Loans::default(),
            broke: false,
            status: None,
            out_headers: HeaderMap::new(),
            out: Vec::new(),
            file: None,
            answer: Some(answer),
            ready: None,
            stream: None,
        });
        let exchange = &raw mut *place;
        let ctx = exchange as *mut c_void;

        // From here to `finish` the exchange is only touched through its pointer, as the
        // services also reach it.
        unsafe {
            (*exchange).view.ctx = ctx;
            match request.body {
                Body::Whole(body) => (*exchange).set_payload(body),
                Body::Pieces(pieces) => {
                    (*exchange).set_payload(Vec::new());
                    (*exchange).pieces = Some(pieces);
                }
            }
            let view = &raw mut (*exchange).view;

            if let Some((last, middlewares)) = services.0.split_last() {
                for service in middlewares {
                    let mid = HttpMid {
                        ctx,
                        req: view,
                        broke: false,
                    };
                    let service: extern "C" fn(*const HttpMid) = std::mem::transmute(*service);
                    service(&mid);
                    if (*exchange).broke { break; }
                }

                if !(*exchange).broke {
                    let wri = HttpWri { ctx, req: view };
                    let last: extern "C" fn(*const HttpReq, *const HttpWri) =
                        std::mem::transmute(*last);
                    last(view, &wri);
                }
            }

            ManuallyDrop::take(&mut place).finish()
        }
    }

    pub fn set_payload(&mut self, mut payload: Vec<u8>) {
        self.view.payload_size = payload.len();
        // most requests have no body, and that takes no memory
        if !payload.is_empty() { payload.push(0); }
        let old = std::mem::replace(&mut self.payload, payload);
        if !old.is_empty() { self.retired.push(old); }
        self.fields = None;
        self.json = None;
        self.view.payload = if self.payload.is_empty() { c"".as_ptr() } else { self.payload.as_ptr() as *const c_char };
    }

    pub fn request_header(&mut self, name: *const c_char) -> *const c_char {
        self.loans.header(&self.headers, name)
    }

    // ── Request ──────────────────────────────────────────────────────────────────────────

    pub fn param(&mut self, name: &str) -> *const c_char {
        match self.params.iter().find(|(known, _)| *known == name) {
            Some((_, value)) => self.loans.lend(value.as_bytes()),
            None => ptr::null(),
        }
    }

    pub fn query(&mut self, name: &str) -> *const c_char {
        let query = self.uri.query().unwrap_or("").as_bytes();
        match form_urlencoded::parse(query).find(|(known, _)| known == name) {
            Some((_, value)) => self.loans.lend(value.as_bytes()),
            None => ptr::null(),
        }
    }

    pub fn cookie(&mut self, name: &str) -> *const c_char {
        // HTTP/2 and HTTP/3 may send one header for each
        let found = self.headers.get_all(header::COOKIE).iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(';'))
            .filter_map(|pair| pair.trim().split_once('='))
            .find(|(known, _)| *known == name)
            .map(|(_, value)| percent_encoding::percent_decode_str(value).collect::<Vec<u8>>());
        found.map_or(ptr::null(), |value| self.loans.lend(&value))
    }

    fn body(&self) -> &[u8] { &self.payload[..self.view.payload_size] }

    fn field(&mut self, name: &str, file: bool) -> Option<&Field> {
        if self.fields.is_none() {
            let kind = self.headers.get(header::CONTENT_TYPE).and_then(|kind| kind.to_str().ok());
            self.fields = Some(form::parse(kind.unwrap_or(""), self.body()));
        }
        self.fields.as_ref()?.iter()
            .find(|field| field.name == name && (!file || field.filename.is_some()))
    }

    pub fn form(&mut self, name: &str) -> *const c_char {
        let value = match self.field(name, false).map(|field| &field.value) {
            Some(Value::Text(text)) => text.clone().into_bytes(),
            Some(Value::Piece(at)) => { let at = at.clone(); self.payload[at].to_vec() }
            None => return ptr::null(),
        };
        self.loans.lend(&value)
    }

    pub fn upload(&mut self, name: &str) -> Upload {
        let nothing = Upload {
            filename: ptr::null(), content_type: ptr::null(), data: ptr::null(), size: 0,
        };
        let Some(Field { filename: Some(filename), content_type, value: Value::Piece(at), .. }) =
            self.field(name, true) else { return nothing };
        let (filename, kind, at) = (filename.clone(), content_type.clone(), at.clone());
        Upload {
            filename: self.loans.lend(filename.as_bytes()),
            content_type: self.loans.lend(kind.as_deref().unwrap_or("application/octet-stream").as_bytes()),
            data: self.payload[at.clone()].as_ptr(),
            size: at.len(),
        }
    }

    /// The upload `name`, or the whole body without it.
    pub fn save(&mut self, name: Option<&str>, path: &str) -> bool {
        let data = match name {
            None => self.body(),
            Some(name) => {
                let Some(Field { value: Value::Piece(at), .. }) = self.field(name, true)
                else { return false };
                let at = at.clone();
                &self.payload[at]
            }
        };
        std::fs::write(path, data).is_ok()
    }

    /// `user.tags.0`; an empty path is the whole document.
    fn json_at(&mut self, path: &str) -> Option<&serde_json::Value> {
        if self.json.is_none() { self.json = Some(serde_json::from_slice(self.body()).ok()); }
        let mut value = self.json.as_ref()?.as_ref()?;
        for name in path.split('.').filter(|_| !path.is_empty()) {
            value = match value {
                serde_json::Value::Array(list) => list.get(name.parse::<usize>().ok()?)?,
                value => value.get(name)?,
            };
        }
        Some(value)
    }

    /// A text as it is, and the others as JSON. Null for a `null` and for what isn't there.
    pub fn json(&mut self, path: &str) -> *const c_char {
        let text = match self.json_at(path) {
            None | Some(serde_json::Value::Null) => return ptr::null(),
            Some(serde_json::Value::String(text)) => text.clone(),
            Some(value) => value.to_string(),
        };
        self.loans.lend(text.as_bytes())
    }

    pub fn json_int(&mut self, path: &str) -> Option<i64> { self.json_at(path)?.as_i64() }
    pub fn json_valid(&mut self) -> bool { self.json_at("").is_some() }

    /// The next piece of the body, in a route that streams it. It waits for the client.
    pub fn read(&mut self) -> Chunk {
        let (piece, state) = match self.pieces.as_mut().map(|pieces| pieces.blocking_recv()) {
            Some(Some(Some(piece))) => (Vec::from(piece), 1),
            // Not a route that streams, or it was already read to the end
            Some(Some(None)) | None => { self.pieces = None; (Vec::new(), 0) }
            Some(None) => (Vec::new(), -1),
        };
        self.piece = piece;
        let size = self.piece.len();
        self.piece.push(0);
        Chunk { data: self.piece.as_ptr() as *const c_char, size, state }
    }

    // ── Response ─────────────────────────────────────────────────────────────────────────

    pub fn set_status(&mut self, code: i64) -> bool {
        if self.answer.is_none() { return false; } // it has already gone
        // 1xx isn't a final response
        let status = u16::try_from(code).ok()
            .filter(|code| (200..600).contains(code))
            .and_then(|code| StatusCode::from_u16(code).ok());
        if status.is_some() { self.status = status; }
        status.is_some()
    }

    /// Refuses what isn't a valid header (also a CR or LF, that would start another one).
    pub fn add_header(&mut self, name: &[u8], value: &[u8]) -> bool {
        let (Ok(name), Ok(value)) = (HeaderName::from_bytes(name), HeaderValue::from_bytes(value))
        else { return false };
        if self.answer.is_none() { return false; }

        if name == header::SET_COOKIE { self.out_headers.append(name, value); }
        else { self.out_headers.insert(name, value); }
        true
    }

    /// As `write`, with the `%` of `printf`.
    ///
    /// # Safety
    /// `types` and `values` are what a `[]dyn` of `count` arguments gives.
    pub unsafe fn write_format(
        &mut self, content_type: Option<&str>, format: &[u8],
        count: usize, types: *const CarlaString, values: *const u8,
    ) -> bool {
        if self.stream.is_none() && self.answer.is_some() {
            if let Some(value) = content_type { self.content_type(value); }
            self.out.reserve(format.len() + 64);
            unsafe { format::format(&mut self.out, format, count, types, values) };
            return true;
        }
        let mut text = Vec::new();
        unsafe { format::format(&mut text, format, count, types, values) };
        self.write(None, &text)
    }

    /// Lives for `max_age` seconds, or until the browser closes with a negative one.
    pub fn set_cookie(&mut self, name: &str, value: &str, max_age: i64) -> bool {
        // RFC 6265: a token. The value is free, as it is encoded.
        if name.is_empty() || !name.bytes().all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c)) {
            return false;
        }
        let value = percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC);
        let mut cookie = format!("{name}={value}; Path=/; HttpOnly; SameSite=Lax");
        if max_age >= 0 { cookie += &format!("; Max-Age={max_age}"); }
        if self.secure { cookie += "; Secure"; }
        self.add_header(b"set-cookie", cookie.as_bytes())
    }

    fn content_type(&mut self, value: &str) {
        // The ones of almost every response are only pointed to
        const KNOWN: [&str; 3] = ["text/plain; charset=utf-8", "application/json", "text/html; charset=utf-8"];
        let value = match KNOWN.iter().find(|known| **known == value) {
            Some(known) => Ok(HeaderValue::from_static(known)),
            None => HeaderValue::from_str(value),
        };
        if let Ok(value) = value {
            self.out_headers.entry(header::CONTENT_TYPE).or_insert(value);
        }
    }

    /// Joins the body. If the response has already started, it goes at once.
    pub fn write(&mut self, content_type: Option<&str>, data: &[u8]) -> bool {
        if self.stream.is_some() { return self.push(data); }
        if self.answer.is_none() { return false; }
        if let Some(value) = content_type { self.content_type(value); }
        self.out.extend_from_slice(data);
        true
    }

    /// Sends it now, and before it the status and the headers if they haven't gone. False
    /// when nobody is listening anymore.
    pub fn send_now(&mut self, data: &[u8]) -> bool {
        if self.stream.is_none() {
            if self.answer.is_none() { return false; }
            let (sender, pieces) = mpsc::channel(QUEUE);
            let failed = Arc::new(AtomicBool::new(false));
            let reply = Reply::Stream { pieces, failed: failed.clone() };
            // `head` still changes the response, and nobody can once `answer` is gone
            let response = self.head().map(|()| reply);
            // The client gets what comes from now on while the service runs
            can_block();
            self.file = None;
            self.stream = Some(Stream { pieces: sender, failed });
            let before = std::mem::take(&mut self.out);
            if !waking(|| self.deliver(response)) || !self.push(&before) { return false; }
        }
        self.push(data)
    }

    fn push(&mut self, data: &[u8]) -> bool {
        let Some(stream) = &self.stream else { return false };
        // An empty piece asks if there is still somebody
        if data.is_empty() { return !stream.pieces.is_closed(); }

        // Without the timers of the runtime, that may be stopping
        let mut piece = Bytes::copy_from_slice(data);
        let start = Instant::now();
        loop {
            match waking(|| stream.pieces.try_send(piece)) {
                Ok(()) => return true,
                Err(mpsc::error::TrySendError::Closed(_)) => return false,
                Err(mpsc::error::TrySendError::Full(back)) => piece = back,
            }
            if !can_block() || start.elapsed() > STALLED {
                stream.failed.store(true, Ordering::SeqCst);
                let (closed, _) = mpsc::channel(1);
                self.stream = Some(Stream { pieces: closed, failed: Arc::default() });
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// One of the Server-Sent Events, which a browser reads with `EventSource`.
    pub fn event(&mut self, name: &str, data: &str) -> bool {
        if self.stream.is_none() {
            self.content_type("text/event-stream");
            self.out_headers.entry(header::CACHE_CONTROL).or_insert(HeaderValue::from_static("no-cache"));
        }
        let mut text = String::new();
        // A line break in the name would start another field
        if !name.is_empty() && !name.contains(['\r', '\n']) { text += &format!("event: {name}\n"); }
        for line in data.replace("\r\n", "\n").split(['\r', '\n']) { text += &format!("data: {line}\n"); }
        text.push('\n');
        self.send_now(text.as_bytes())
    }

    /// False when there is no such file, and then nothing changes.
    pub fn send_file(&mut self, path: &str, save_as: Option<&str>) -> bool {
        if self.answer.is_none() { return false; }
        let Some(file) = Opened::open(Path::new(path)) else { return false };
        if let Some(value) = save_as.and_then(files::attachment) {
            self.out_headers.insert(header::CONTENT_DISPOSITION, value);
        }
        self.file = Some(file);
        true
    }

    /* The status and the headers, ready to go */
    fn head(&mut self) -> Response<()> {
        if self.status.is_none() && self.out.starts_with(b"HTTP/1.") { self.parse_raw(); }

        // They belong to one connection of HTTP/1.1; HTTP/2 and HTTP/3 forbid them. The
        // transport adds the length.
        const HOP: [&str; 6] = ["connection", "keep-alive", "proxy-connection", "transfer-encoding",
                                "upgrade", "content-length"];
        if self.out_headers.keys().any(|name| HOP.contains(&name.as_str())) {
            for name in HOP { self.out_headers.remove(name); }
        }
        let mut response = Response::new(());
        *response.status_mut() = self.status.unwrap_or(StatusCode::OK);
        *response.headers_mut() = std::mem::take(&mut self.out_headers);
        response
    }

    fn deliver(&mut self, response: Response<Reply>) -> bool {
        match self.answer.take() {
            None => false,
            Some(Some(answer)) => answer.send(response).is_ok(),
            Some(None) => { self.ready = Some(response); true }
        }
    }

    fn finish(mut self) -> Option<Response<Reply>> {
        // The end of the stream is the end of its channel
        if self.answer.is_some() {
            let head = self.head();
            let response = match self.file.take() {
                Some(file) => file.respond(&self.method, &self.headers, head),
                None => head.map(|()| Reply::Full(std::mem::take(&mut self.out).into())),
            };
            self.deliver(response);
        }
        self.ready.take()
    }

    /* A response written by hand, with `send_raw` */
    fn parse_raw(&mut self) {
        let Some(end) = self.out.windows(4).position(|window| window == b"\r\n\r\n") else { return };
        let body = self.out.split_off(end + 4);
        let head = std::mem::replace(&mut self.out, body);
        let head = String::from_utf8_lossy(&head[..end]).into_owned();

        let mut lines = head.split("\r\n");
        if let Some(code) = lines.next().and_then(|line| line.split(' ').nth(1)) {
            self.set_status(code.parse().unwrap_or(0));
        }
        for line in lines {
            if let Some((name, value)) = line.split_once(':') {
                self.add_header(name.trim().as_bytes(), value.trim().as_bytes());
            }
        }
    }
}
