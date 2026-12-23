//! Real clients against a real server, one for each test, in every version of HTTP.

use std::{
    ffi::{CStr, CString, c_char, c_void},
    ptr,
    sync::{Arc, atomic::{AtomicI64, Ordering}},
    thread::JoinHandle,
    time::Duration,
};

use bytes::{Buf, Bytes};
use futures_util::{SinkExt, StreamExt};
use http::{Request, StatusCode, Version};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::pki_types::{CertificateDer, ServerName};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, protocol::{CloseFrame, Role}},
};

use crate::{
    exchange::Services,
    files::Folder,
    methods::Method,
    middleware::HttpMid,
    request::HttpReq,
    router::Target,
    server::Server,
    tls::Identity,
    websocket::{MAX_MESSAGE, WsConn, WsHandlers, WsMsg, WsRoute},
    writer::HttpWri,
    *,
};

// ── What Carla would have on the other side ──────────────────────────────────────────────

fn c(text: &str) -> CString { CString::new(text).unwrap() }

extern "C" fn echo(req: *const HttpReq, wri: *const HttpWri) {
    let (req, wri) = unsafe { (&*req, &*wri) };
    unsafe {
        http_res_header(wri.ctx, c"x-version".as_ptr(), req.version);
        http_res_header(wri.ctx, c"x-query".as_ptr(), req.query);
        http_res_write(wri.ctx, ptr::null(), req.payload as *const u8, req.payload_size as i64);
    }
}

fn write(ctx: *mut c_void, kind: Option<&CStr>, text: &CStr) {
    let (kind, data) = (kind.map_or(ptr::null(), CStr::as_ptr), text.to_bytes());
    assert_eq!(unsafe { http_res_write(ctx, kind, data.as_ptr(), data.len() as i64) }, 1);
}

extern "C" fn html(_: *const HttpReq, wri: *const HttpWri) {
    let wri = unsafe { &*wri };
    write(wri.ctx, Some(c"text/html; charset=utf-8"), c"<b>oi</b>");
}

extern "C" fn raw(_: *const HttpReq, wri: *const HttpWri) {
    let wri = unsafe { &*wri };
    write(wri.ctx, None, c"HTTP/1.1 201 Created\r\nConnection: close\r\nX-A: 1\r\nConte");
    write(wri.ctx, None, c"nt-Length: 2\r\n\r\nok");
}

extern "C" fn headers(req: *const HttpReq, wri: *const HttpWri) {
    let (req, wri) = unsafe { (&*req, &*wri) };
    unsafe {
        let agent = http_req_header(req.ctx, c"X-Agent".as_ptr());
        assert_eq!(agent, http_req_header(req.ctx, c"x-agent".as_ptr()));
        assert!(http_req_header(req.ctx, c"x-missing".as_ptr()).is_null());
        assert_eq!(http_res_header(wri.ctx, c"x-bad".as_ptr(), c"a\r\nx-injected: 1".as_ptr()), 0);
        assert_eq!(http_res_header(wri.ctx, c"x bad".as_ptr(), c"a".as_ptr()), 0);
        assert_eq!(http_res_status(wri.ctx, 101), 0);
        assert_eq!(http_res_status(wri.ctx, 99999), 0);
        assert_eq!(http_res_status(wri.ctx, 418), 1);
        write(wri.ctx, Some(c"text/plain; charset=utf-8"), CStr::from_ptr(agent));
    }
}

extern "C" fn rewrite(mid: *const HttpMid) {
    let mid = unsafe { &*mid };
    assert_eq!(unsafe { http_req_payload(mid.ctx, c"rewritten".as_ptr().cast(), 9) }, 1);
}

extern "C" fn cut(mid: *const HttpMid) {
    let mid = unsafe { &*mid };
    // a piece of the payload itself, with a NUL
    unsafe {
        let payload = (*mid.req).payload as *const u8;
        assert_eq!(http_req_payload(mid.ctx, payload.add(1), 3), 1);
        assert_eq!((*mid.req).payload_size, 3);
        assert_eq!(http_req_payload(mid.ctx, ptr::null(), 3), 0);
    }
}

extern "C" fn refuse(mid: *const HttpMid) {
    let mid = unsafe { &*mid };
    unsafe { http_res_status(mid.ctx, 403); http_mid_break(mid.ctx); }
}

extern "C" fn unreachable(_: *const HttpReq, wri: *const HttpWri) {
    unsafe { http_res_status((*wri).ctx, 500) };
}

unsafe fn show(text: *const c_char) -> String {
    if text.is_null() { return "nil".into(); }
    unsafe { CStr::from_ptr(text) }.to_str().unwrap().to_owned()
}

unsafe fn answer(ctx: *mut c_void, text: String) {
    assert_eq!(unsafe { http_res_write(ctx, ptr::null(), text.as_ptr(), text.len() as i64) }, 1);
}

extern "C" fn read(req: *const HttpReq, _: *const HttpWri) { unsafe {
    let ctx = (*req).ctx;
    let mut out = vec![show(http_req_param(ctx, c"id".as_ptr()))];
    for name in [c"q", c"empty", c"none", c"nul"] { out.push(show(http_req_query(ctx, name.as_ptr()))); }
    for name in [c"a", c"b"] { out.push(show(http_req_cookie(ctx, name.as_ptr()))); }
    for path in [c"user.name", c"user.tags.1", c"user", c"user.x", c"nothing", c"user.tags.-1"] {
        out.push(show(http_req_json(ctx, path.as_ptr())));
    }
    out.push(http_req_json_int(ctx, c"n".as_ptr(), -1).to_string());
    out.push(http_req_json_int(ctx, c"user.name".as_ptr(), -1).to_string());
    out.push(http_req_json_valid(ctx).to_string());
    out.push(http_text_int(http_req_query(ctx, c"n".as_ptr()), 9).to_string());
    assert_eq!(http_res_cookie(ctx, c"s".as_ptr(), c"a b;c".as_ptr(), 60), 1);
    assert_eq!(http_res_cookie(ctx, c"s;x".as_ptr(), c"a".as_ptr(), 60), 0);
    answer(ctx, out.join("|"));
} }

extern "C" fn form(req: *const HttpReq, _: *const HttpWri) { unsafe {
    let ctx = (*req).ctx;
    let file = http_req_upload(ctx, c"file".as_ptr());
    let data = if file.data.is_null() { &[] } else { std::slice::from_raw_parts(file.data, file.size) };
    assert!(http_req_upload(ctx, c"text".as_ptr()).data.is_null());
    answer(ctx, format!("{}|{}|{}|{data:?}", show(http_req_form(ctx, c"text".as_ptr())),
        show(file.filename), show(file.content_type)));
} }

static GO_ON: std::sync::Mutex<()> = std::sync::Mutex::new(());
extern "C" fn stream(_: *const HttpReq, wri: *const HttpWri) { unsafe {
    let ctx = (*wri).ctx;
    http_res_header(ctx, c"x-a".as_ptr(), c"1".as_ptr());
    assert_eq!(http_res_event(ctx, c"tick".as_ptr(), b"one\ntwo".as_ptr(), 7), 1);
    assert_eq!(http_res_status(ctx, 500), 0);
    // the client has to get the first one while the service is still here
    while GO_ON.try_lock().is_err() { http_sleep(1); }
    for _ in 0..100 { assert_eq!(http_res_send(ctx, [b'x'; 50_000].as_ptr(), 50_000), 1); }
    answer(ctx, "end".into());
} }

static LEFT: AtomicI64 = AtomicI64::new(0);
extern "C" fn endless(req: *const HttpReq, wri: *const HttpWri) { unsafe {
    while http_res_send((*wri).ctx, b"tick".as_ptr(), 4) == 1 { http_sleep(1); }
    if show((*req).path) == "/endless" { LEFT.fetch_add(1, Ordering::SeqCst); }
} }

extern "C" fn upload(req: *const HttpReq, _: *const HttpWri) { unsafe {
    let (mut size, mut sum) = (0, 0u64);
    let state = loop {
        let chunk = http_req_read((*req).ctx);
        if chunk.state != 1 { break chunk.state; }
        size += chunk.size;
        sum += std::slice::from_raw_parts(chunk.data as *const u8, chunk.size).iter()
            .map(|c| *c as u64).sum::<u64>();
    };
    assert_eq!(http_req_read((*req).ctx).state, state);
    if state == -1 { CUT.fetch_add(1, Ordering::SeqCst); }
    answer((*req).ctx, format!("{size} {sum} {state}"));
} }
static CUT: AtomicI64 = AtomicI64::new(0);

/* secret.txt is out of the folder, and `link` goes to it */
static FOLDER: std::sync::LazyLock<std::path::PathBuf> = std::sync::LazyLock::new(|| {
    let root = std::env::temp_dir().join(format!("carla-http-files-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let public = root.join("public");
    std::fs::create_dir_all(public.join("sub")).unwrap();
    std::fs::write(root.join("secret.txt"), "secret").unwrap();
    std::fs::write(public.join("a b.txt"), "0123456789").unwrap();
    std::fs::write(public.join(".env"), "secret").unwrap();
    std::fs::write(public.join("sub/index.html"), "index").unwrap();
    std::fs::write(public.join("big.bin"), big()).unwrap();
    std::os::unix::fs::symlink(root.join("secret.txt"), public.join("link")).unwrap();
    public
});
fn big() -> Vec<u8> { (0..5_000_000u32).map(|i| (i % 251) as u8).collect() }

extern "C" fn file(_: *const HttpReq, wri: *const HttpWri) { unsafe {
    let ctx = (*wri).ctx;
    assert_eq!(http_res_file(ctx, c"/nothing".as_ptr(), ptr::null()), 0);
    assert_eq!(http_res_file(ctx, c"/tmp".as_ptr(), ptr::null()), 0);
    let path = c(FOLDER.join("a b.txt").to_str().unwrap());
    assert_eq!(http_res_file(ctx, path.as_ptr(), c"é\".txt".as_ptr()), 1);
} }

static STOPPED: std::sync::Mutex<usize> = std::sync::Mutex::new(0);
extern "C" fn stop(_: *const HttpReq, wri: *const HttpWri) {
    let wri = unsafe { &*wri };
    unsafe { http_stop(*STOPPED.lock().unwrap() as *mut c_void) };
    std::thread::sleep(Duration::from_millis(100));
    write(wri.ctx, Some(c"text/plain; charset=utf-8"), c"bye");
}

// The tuple of the WebSocket: |int count, c_strz name, AtomicI64* closed|
#[repr(C)]
struct Chat { count: i64, name: *const c_char, closed: *const AtomicI64 }

extern "C" fn on_open(state: *mut c_void, conn: *const WsConn) {
    let (chat, conn) = unsafe { (&*(state as *mut Chat), &*conn) };
    assert!(state as usize % 16 == 0 && chat.count == 40);
    let origin = http_ws_header(conn.id, c"origin".as_ptr());
    let origin = if origin.is_null() { c"none" } else { unsafe { CStr::from_ptr(origin) } };
    let name = unsafe { CStr::from_ptr(chat.name) };
    let hello = format!("{} {}", name.to_str().unwrap(), origin.to_str().unwrap());
    assert_eq!(unsafe { http_ws_send(conn.id, hello.as_ptr(), hello.len() as i64, 0) }, 1);
}

extern "C" fn on_message(state: *mut c_void, conn: *const WsConn, msg: *const WsMsg) {
    let (chat, conn, msg) = unsafe { (&mut *(state as *mut Chat), &*conn, &*msg) };
    chat.count += 1;
    let data = unsafe { std::slice::from_raw_parts(msg.data as *const u8, msg.size) };
    unsafe { assert_eq!(*msg.data.add(msg.size), 0) };
    if data == b"close" { http_ws_close(conn.id, 4001); return; }
    if let Some(news) = data.strip_prefix(b"all:") {
        unsafe { http_ws_broadcast(conn.room, 0, news.as_ptr(), news.len() as i64, 0) };
        return;
    }
    if msg.binary {
        unsafe { http_ws_send(conn.id, data.as_ptr(), data.len() as i64, 1) };
        return;
    }
    assert_eq!(unsafe { http_ws_send(conn.id, [0xffu8].as_ptr(), 1, 0) }, 0, "not UTF-8");
    let answer = format!("{}:{}", chat.count, String::from_utf8_lossy(data));
    unsafe { http_ws_send(conn.id, answer.as_ptr(), answer.len() as i64, 0) };
}

extern "C" fn on_close(state: *mut c_void, _: *const WsConn, code: i64) {
    unsafe { (*(*(state as *mut Chat)).closed).store(code, Ordering::SeqCst) };
}

// ── Harness ──────────────────────────────────────────────────────────────────────────────

struct Running {
    server: Arc<Server>,
    root: Option<CertificateDer<'static>>,
    closed: &'static AtomicI64,
    thread: Option<JoinHandle<()>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.server.stop();
        let result = self.thread.take().unwrap().join();
        if !std::thread::panicking() { result.unwrap(); }
    }
}

impl Running {
    fn new(secure: bool) -> Self {
        let identity = secure.then(|| Identity::self_signed().unwrap());
        let root = identity.as_ref().map(Identity::root);
        let server = Server::open("127.0.0.1", 0, identity).unwrap();
        let closed: &'static AtomicI64 = Box::leak(Box::new(AtomicI64::new(0)));

        let route = |method, path: &str, services: &[usize]| {
            let target = Target {
                services: Services::new(services.to_vec()), streaming: path.ends_with("/upload"),
                fast: path.starts_with("/fast"), pace: Box::leak(Box::new(crate::pace::Pace::new())),
            };
            assert!(server.add_route(method, path, target));
        };
        route(Method::POST, "/echo", &[echo as *const () as usize]);
        route(Method::GET, "/html", &[html as *const () as usize]);
        route(Method::GET, "/raw", &[raw as *const () as usize]);
        route(Method::GET, "/headers", &[headers as *const () as usize]);
        route(Method::POST, "/rewrite", &[rewrite as *const () as usize, echo as *const () as usize]);
        route(Method::POST, "/cut", &[cut as *const () as usize, echo as *const () as usize]);
        route(Method::GET, "/refuse", &[refuse as *const () as usize, unreachable as *const () as usize]);
        route(Method::GET, "/users/:id", &[read as *const () as usize]);
        route(Method::POST, "/users/:id", &[read as *const () as usize]);
        route(Method::POST, "/form", &[form as *const () as usize]);
        route(Method::GET, "/stream", &[stream as *const () as usize]);
        route(Method::GET, "/endless", &[endless as *const () as usize]);
        route(Method::POST, "/upload", &[upload as *const () as usize]);
        route(Method::POST, "/fast", &[echo as *const () as usize]);
        route(Method::GET, "/fast/endless", &[endless as *const () as usize]);
        route(Method::POST, "/keep", &[keep as *const () as usize]);
        route(Method::GET, "/finishes", &[finishes as *const () as usize]);
        for path in ["/turns/block", "/turns/sleep", "/turns/stream"] {
            route(Method::GET, path, &[turns as *const () as usize]);
        }
        route(Method::GET, "/nap", &[nap as *const () as usize]);
        route(Method::GET, "/file", &[file as *const () as usize]);
        server.add_folder("/static/", Folder::new(FOLDER.to_str().unwrap()).unwrap());
        route(Method::GET, "/stop", &[stop as *const () as usize]);

        let chat = Chat { count: 40, name: c"carla".as_ptr(), closed };
        let handlers = WsHandlers {
            state: &chat as *const Chat as *const c_void,
            size: size_of::<Chat>(),
            on_open: Some(on_open),
            on_message: Some(on_message),
            on_close: Some(on_close),
        };
        server.add_websocket("/chat", unsafe { WsRoute::new(&handlers) });

        let thread = Some(std::thread::spawn({
            let server = server.clone();
            move || server.run().unwrap()
        }));
        Self { server, root, closed, thread }
    }

    async fn closed_with(&self, code: i64) {
        for _ in 0..500 {
            if self.closed.load(Ordering::SeqCst) == code { return; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("on_close: {} instead of {code}", self.closed.load(Ordering::SeqCst));
    }

    async fn tcp(&self) -> TcpStream { TcpStream::connect(self.server.addr).await.unwrap() }

    fn client(&self, alpn: &[u8]) -> rustls::ClientConfig {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(self.root.clone().unwrap()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions().unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![alpn.to_vec()];
        config
    }

    async fn tls(&self, alpn: &[u8]) -> tokio_rustls::client::TlsStream<TcpStream> {
        let connector = tokio_rustls::TlsConnector::from(Arc::new(self.client(alpn)));
        let name = ServerName::try_from("localhost").unwrap();
        let stream = connector.connect(name, self.tcp().await).await.unwrap();
        assert_eq!(stream.get_ref().1.alpn_protocol(), Some(alpn));
        stream
    }

    async fn h2(&self) -> hyper::client::conn::http2::SendRequest<Full<Bytes>> {
        let io = TokioIo::new(self.tls(b"h2").await);
        let (send, connection) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), io).await.unwrap();
        tokio::spawn(connection);
        send
    }

    async fn h3(&self) -> H3 {
        let config = quinn::crypto::rustls::QuicClientConfig::try_from(self.client(b"h3")).unwrap();
        let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(config)));
        let quic = endpoint.connect(self.server.addr, "localhost").unwrap().await.unwrap();
        let (mut connection, send) = h3::client::builder()
            .enable_extended_connect(true)
            .build::<_, _, Bytes>(h3_quinn::Connection::new(quic)).await.unwrap();
        tokio::spawn(async move { connection.wait_idle().await });
        H3 { send, _endpoint: endpoint }
    }
}

type Stream3 = h3::client::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>;
struct H3 {
    send: h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    _endpoint: quinn::Endpoint,
}

impl H3 {
    async fn request(&mut self, method: &str, path: &str, body: &[u8]) -> (http::response::Parts, Bytes) {
        self.with(method, path, &[("x-agent", "h3")], body).await
    }

    async fn with(&mut self, method: &str, path: &str, headers: &[(&str, &str)], body: &[u8])
        -> (http::response::Parts, Bytes)
    {
        let mut request = Request::builder().method(method).uri(format!("https://localhost{path}"));
        for (name, value) in headers { request = request.header(*name, *value); }
        let request = request.body(()).unwrap();
        let mut stream = self.send.send_request(request).await.unwrap();
        if !body.is_empty() {
            // the server may refuse it half way
            let _ = stream.send_data(Bytes::copy_from_slice(body)).await;
        }
        let _ = stream.finish().await;
        let (parts, ()) = stream.recv_response().await.unwrap().into_parts();
        let mut data = Vec::new();
        while let Some(chunk) = stream.recv_data().await.unwrap() {
            let mut reader = chunk.reader();
            std::io::Read::read_to_end(&mut reader, &mut data).unwrap();
        }
        (parts, data.into())
    }
}

fn request(method: &str, path: &str, body: &[u8]) -> Request<Full<Bytes>> {
    Request::builder().method(method).uri(format!("https://localhost{path}"))
        .header("host", "localhost").header("x-agent", "tcp")
        .body(Full::new(Bytes::copy_from_slice(body))).unwrap()
}

/* The same conversation whatever is under the WebSocket */
async fn talk<S: AsyncRead + AsyncWrite + Unpin>(mut socket: WebSocketStream<S>, origin: &str) -> WebSocketStream<S> {
    assert_eq!(socket.next().await.unwrap().unwrap(), Message::text(format!("carla {origin}")));
    // `count` belongs to the connection and goes on between messages
    socket.send(Message::text("a")).await.unwrap();
    socket.send(Message::text("é")).await.unwrap();
    assert_eq!(socket.next().await.unwrap().unwrap(), Message::text("41:a"));
    assert_eq!(socket.next().await.unwrap().unwrap(), Message::text("42:é"));

    let big: Bytes = (0..300_000u32).map(|i| i as u8).collect::<Vec<_>>().into();
    socket.send(Message::Binary(big.clone())).await.unwrap();
    assert_eq!(socket.next().await.unwrap().unwrap(), Message::Binary(big));
    socket
}

async fn hang_up<S: AsyncRead + AsyncWrite + Unpin>(mut socket: WebSocketStream<S>) {
    let frame = CloseFrame { code: 1000.into(), reason: "".into() };
    socket.send(Message::Close(Some(frame.clone()))).await.unwrap();
    assert_eq!(socket.next().await.unwrap().unwrap(), Message::Close(Some(frame)));
    assert!(!matches!(socket.next().await, Some(Ok(_))));
}

async fn client<S: AsyncRead + AsyncWrite + Unpin>(io: S) -> WebSocketStream<S> {
    WebSocketStream::from_raw_socket(io, Role::Client, None).await
}

async fn ws1(running: &Running) -> WebSocketStream<TcpStream> {
    let stream = running.tcp().await;
    let url = format!("ws://{}/chat", running.server.addr);
    tokio_tungstenite::client_async(url, stream).await.unwrap().0
}

fn tunnel_request() -> http::request::Builder {
    Request::builder().method("CONNECT").uri("https://localhost/chat")
        .header("sec-websocket-version", "13").header("origin", "https://x.y")
}

/* Every test ends, even when something waits forever */
fn run(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
        .block_on(async { timeout(Duration::from_secs(20), test).await.expect("too slow") });
}

// ── HTTP/3 ───────────────────────────────────────────────────────────────────────────────

#[test]
fn h3_requests() { run(async {
    let running = Running::new(true);
    let mut h3 = running.h3().await;

    let (parts, body) = h3.request("POST", "/echo?a=1&b=2", b"with\0nul").await;
    assert_eq!((parts.status, &body[..]), (StatusCode::OK, &b"with\0nul"[..]));
    assert_eq!(parts.headers["x-version"], "HTTP/3");
    assert_eq!(parts.headers["x-query"], "a=1&b=2");
    assert_eq!(parts.headers["content-length"], "8");

    let big = vec![b'x'; 3_000_000];
    assert_eq!(h3.request("POST", "/echo", &big).await.1, big);

    let (parts, body) = h3.request("HEAD", "/html", b"").await;
    assert_eq!((parts.status, body.len()), (StatusCode::OK, 0));
    assert_eq!(parts.headers["content-length"], "9");

    assert_eq!(h3.request("GET", "/nothing", b"").await.0.status, StatusCode::NOT_FOUND);
    let (parts, _) = h3.request("DELETE", "/html", b"").await;
    assert_eq!(parts.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(parts.headers["allow"], "GET");
    assert_eq!(h3.request("GET", "/chat", b"").await.0.status, StatusCode::UPGRADE_REQUIRED);
}); }

#[test]
fn h3_multiplexes() { run(async {
    let running = Running::new(true);
    let h3 = running.h3().await;
    let requests = (0..50).map(|i| {
        let mut h3 = H3 { send: h3.send.clone(), _endpoint: h3._endpoint.clone() };
        tokio::spawn(async move {
            let text = format!("request {i}");
            assert_eq!(h3.request("POST", "/echo", text.as_bytes()).await.1, text);
        })
    }).collect::<Vec<_>>();
    for request in requests { request.await.unwrap(); }
}); }

#[test]
fn h3_refuses_a_big_body() { run(async {
    let running = Running::new(true);
    let mut h3 = running.h3().await;
    let (parts, _) = h3.request("POST", "/echo", &vec![0; 16 * 1024 * 1024 + 1]).await;
    assert_eq!(parts.status, StatusCode::PAYLOAD_TOO_LARGE);
    // the connection goes on
    assert_eq!(h3.request("POST", "/echo", b"x").await.1, "x");
}); }

#[test]
fn h3_websocket() { run(async {
    let running = Running::new(true);
    let mut h3 = running.h3().await;
    let request = tunnel_request().extension(h3::ext::Protocol::WEBSOCKET).body(()).unwrap();
    let mut stream: Stream3 = h3.send.send_request(request).await.unwrap();
    assert_eq!(stream.recv_response().await.unwrap().status(), StatusCode::OK);

    let (near, far) = tokio::io::duplex(64 * 1024);
    let (mut send, mut receive) = stream.split();
    let (mut read, mut write) = tokio::io::split(far);
    tokio::spawn(async move {
        while let Ok(Some(mut chunk)) = receive.recv_data().await {
            if write.write_all_buf(&mut chunk).await.is_err() { return; }
        }
        let _ = write.shutdown().await;
    });
    tokio::spawn(async move {
        let mut buffer = bytes::BytesMut::new();
        while let Ok(1..) = read.read_buf(&mut buffer).await {
            send.send_data(buffer.split().freeze()).await.unwrap();
        }
        let _ = send.finish().await;
    });
    hang_up(talk(client(near).await, "https://x.y").await).await;
    running.closed_with(1000).await;
}); }

// ── HTTP/2 ───────────────────────────────────────────────────────────────────────────────

#[test]
fn h2_requests() { run(async {
    let running = Running::new(true);
    let mut h2 = running.h2().await;
    let response = h2.send_request(request("POST", "/echo?q", b"hi")).await.unwrap();
    assert_eq!(response.version(), Version::HTTP_2);
    assert_eq!(response.headers()["x-version"], "HTTP/2");
    let port = running.server.addr.port();
    assert_eq!(response.headers()["alt-svc"], format!("h3=\":{port}\"; ma=86400"));
    assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), "hi");

    // the connection headers of a raw response can't be in HTTP/2
    let response = h2.send_request(request("GET", "/raw", b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(response.headers()["x-a"], "1");
    assert!(!response.headers().contains_key("connection"));
    assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), "ok");
}); }

#[test]
fn h2_websocket() { run(async {
    let running = Running::new(true);
    let mut h2 = running.h2().await;
    // the client has to see the settings of the server first
    h2.send_request(request("GET", "/html", b"")).await.unwrap();
    let request = tunnel_request()
        .extension(hyper::ext::Protocol::from_static("websocket"))
        .body(Full::default()).unwrap();
    let mut response = h2.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let stream = hyper::upgrade::on(&mut response).await.unwrap();
    hang_up(talk(client(TokioIo::new(stream)).await, "https://x.y").await).await;
    running.closed_with(1000).await;
}); }

#[test]
fn h2_without_tls() { run(async {
    let running = Running::new(false);
    let io = TokioIo::new(running.tcp().await);
    let (mut send, connection) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), io).await.unwrap();
    tokio::spawn(connection);
    let response = send.send_request(request("POST", "/echo", b"hi")).await.unwrap();
    assert_eq!(response.headers()["x-version"], "HTTP/2");
    assert!(!response.headers().contains_key("alt-svc"));
}); }

// ── HTTP/1.1 ─────────────────────────────────────────────────────────────────────────────

async fn h1(running: &Running, text: &str) -> String {
    let mut stream = running.tcp().await;
    stream.write_all(text.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    answer
}

#[test]
fn h1_requests() { run(async {
    let running = Running::new(false);
    let answer = h1(&running,
        "POST /echo HTTP/1.1\r\nHost: a\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n\
         3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n").await;
    assert!(answer.starts_with("HTTP/1.1 200 OK\r\n") && answer.ends_with("\r\n\r\nabcde"), "{answer}");

    let answer = h1(&running, "GET /headers HTTP/1.1\r\nHost: a\r\nX-Agent: me\r\nConnection: close\r\n\r\n").await;
    assert!(answer.starts_with("HTTP/1.1 418") && answer.ends_with("\r\n\r\nme"), "{answer}");
    assert!(!answer.contains("injected"));

    let answer = h1(&running, "GET /html HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n").await;
    assert!(answer.to_lowercase().contains("content-type: text/html; charset=utf-8\r\n"), "{answer}");
}); }

#[test]
fn middlewares() { run(async {
    let running = Running::new(true);
    let mut h3 = running.h3().await;
    assert_eq!(h3.request("POST", "/rewrite", b"original").await.1, "rewritten");
    assert_eq!(h3.request("POST", "/cut", b"ab\0cd").await.1, &b"b\0c"[..]);
    assert_eq!(h3.request("GET", "/refuse", b"").await.0.status, StatusCode::FORBIDDEN);
}); }

#[test]
fn h1_websocket() { run(async {
    let running = Running::new(false);
    hang_up(talk(ws1(&running).await, "none").await).await;
    running.closed_with(1000).await;

    let mut stream = running.tcp().await;
    stream.write_all(b"GET /chat HTTP/1.1\r\nHost: a\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
        Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 8\r\n\r\n").await.unwrap();
    let mut start = [0; 12];
    stream.read_exact(&mut start).await.unwrap();
    assert_eq!(&start, b"HTTP/1.1 400");
}); }

// ── Reading the request ──────────────────────────────────────────────────────────────────

#[test]
fn reads_the_request() { run(async {
    let running = Running::new(true);
    let mut h3 = running.h3().await;
    let (parts, body) = h3.with("POST", "/users/a%2Fb?q=x+%C3%A9&empty=&nul=%00&n=12",
        &[("cookie", "a=1; c=2"), ("cookie", "b=x%20y")],
        r#"{"user":{"name":"Ana","tags":[1,"t"],"x":null},"n":7}"#.as_bytes()).await;
    assert_eq!(body, "a/b|x é||nil|nil|1|x y|Ana|t|{\"name\":\"Ana\",\"tags\":[1,\"t\"],\"x\":null}|nil|nil|nil|7|-1|1|12");
    assert_eq!(parts.headers["set-cookie"],
        "s=a%20b%3Bc; Path=/; HttpOnly; SameSite=Lax; Max-Age=60; Secure");
    let (_, body) = h3.with("GET", "/users/1", &[], b"").await;
    assert_eq!(body, "1|nil|nil|nil|nil|nil|nil|nil|nil|nil|nil|nil|nil|-1|-1|0|9");

    let kind = ("content-type", "multipart/form-data; boundary=B");
    let (_, body) = h3.with("POST", "/form", &[kind],
        b"--B\r\nContent-Disposition: form-data; name=\"text\"\r\n\r\nhi\r\n--B\r\n\
        Content-Disposition: form-data; name=\"file\"; filename=\"a.png\"\r\nContent-Type: image/png\r\n\r\n\
        \x00\x01\r\n--B--\r\n").await;
    assert_eq!(body, "hi|a.png|image/png|[0, 1]");
    let kind = ("content-type", "application/x-www-form-urlencoded");
    assert_eq!(h3.with("POST", "/form", &[kind], b"text=a%20b").await.1, "a b|nil|nil|[]");
}); }

#[test]
fn max_body() { run(async {
    let running = Running::new(true);
    running.server.set_max_body(4);
    let mut h3 = running.h3().await;
    assert_eq!(h3.request("POST", "/echo", b"1234").await.1, "1234");
    assert_eq!(h3.request("POST", "/echo", b"12345").await.0.status, StatusCode::PAYLOAD_TOO_LARGE);
    let mut h2 = running.h2().await;
    let response = h2.send_request(request("POST", "/echo", b"12345")).await.unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}); }

#[test]
fn streams_the_request() { run(async {
    let running = Running::new(true);
    // more than what fits in a body that is read whole
    let data = vec![1u8; 20_000_000];
    let mut h3 = running.h3().await;
    assert_eq!(h3.request("POST", "/upload", &data).await.1, "20000000 20000000 0");
    assert_eq!(h3.request("POST", "/upload", b"").await.1, "0 0 0");
    let mut h2 = running.h2().await;
    let response = h2.send_request(request("POST", "/upload", &data)).await.unwrap();
    assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), "20000000 20000000 0");

    // a client that goes away in the middle isn't the end of the body
    let mut lost = running.tls(b"http/1.1").await;
    lost.write_all(b"POST /upload HTTP/1.1\r\nHost: a\r\nContent-Length: 10\r\n\r\nabc").await.unwrap();
    lost.flush().await.unwrap();
    drop(lost);
    while CUT.load(Ordering::SeqCst) == 0 { tokio::time::sleep(Duration::from_millis(5)).await; }
}); }

// ── Streams and files ────────────────────────────────────────────────────────────────────

#[test]
fn streams_the_response() {
    // only one at a time holds the service back
    let first = "event: tick\ndata: one\ndata: two\n\n";
    let size = first.len() + 5_000_000 + 3;
    run(async {
        let running = Running::new(true);
        let mut h3 = running.h3().await;
        let hold = GO_ON.lock().unwrap();
        let request = Request::get("https://localhost/stream").body(()).unwrap();
        let mut stream = h3.send.send_request(request).await.unwrap();
        stream.finish().await.unwrap();
        let response = stream.recv_response().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        assert_eq!(response.headers()["x-a"], "1");
        assert!(!response.headers().contains_key("content-length"));
        let mut got = 0;
        let mut chunk = stream.recv_data().await.unwrap().unwrap();
        assert_eq!(chunk.copy_to_bytes(chunk.remaining()), first);
        got += first.len();
        drop(hold);
        while let Some(chunk) = stream.recv_data().await.unwrap() { got += chunk.remaining(); }
        assert_eq!(got, size);
    });
    run(async {
        let running = Running::new(true);
        let mut h2 = running.h2().await;
        let response = h2.send_request(request("GET", "/stream", b"")).await.unwrap();
        assert_eq!(response.into_body().collect().await.unwrap().to_bytes().len(), size);
        // chunked
        let running = Running::new(false);
        let answer = h1(&running, "GET /stream HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n").await;
        assert!(answer.len() > size && answer.ends_with("\r\n3\r\nend\r\n0\r\n\r\n"));
    });
}

#[test]
fn stream_notices_who_left() { run(async {
    let running = Running::new(true);
    let left = async |count| while LEFT.load(Ordering::SeqCst) != count {
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let mut h3 = running.h3().await;
    let request3 = Request::get("https://localhost/endless").body(()).unwrap();
    let mut stream = h3.send.send_request(request3).await.unwrap();
    stream.finish().await.unwrap();
    stream.recv_response().await.unwrap();
    stream.recv_data().await.unwrap().unwrap();
    stream.stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
    left(1).await;

    let mut h2 = running.h2().await;
    drop(h2.send_request(request("GET", "/endless", b"")).await.unwrap());
    left(2).await;

    // nobody reads the body of a HEAD
    assert!(h3.request("HEAD", "/endless", b"").await.1.is_empty());
    left(3).await;
}); }

#[test]
fn files() { run(async {
    let running = Running::new(true);
    let mut h3 = running.h3().await;

    let (parts, body) = h3.request("GET", "/static/a%20b.txt", b"").await;
    assert_eq!((parts.status, &body[..]), (StatusCode::OK, &b"0123456789"[..]));
    assert_eq!(parts.headers["content-type"], "text/plain; charset=utf-8");
    assert_eq!(parts.headers["content-length"], "10");
    let etag = parts.headers["etag"].to_str().unwrap().to_owned();
    assert_eq!(h3.request("GET", "/static/big.bin", b"").await.1, big());

    let (parts, body) = h3.with("GET", "/static/a%20b.txt", &[("if-none-match", &etag)], b"").await;
    assert_eq!((parts.status, body.len()), (StatusCode::NOT_MODIFIED, 0));
    let (parts, body) = h3.with("GET", "/static/a%20b.txt", &[("range", "bytes=2-4")], b"").await;
    assert_eq!((parts.status, &body[..]), (StatusCode::PARTIAL_CONTENT, &b"234"[..]));
    assert_eq!(parts.headers["content-range"], "bytes 2-4/10");
    let (_, body) = h3.with("GET", "/static/a%20b.txt",
        &[("range", "bytes=2-4"), ("if-range", "\"old\"")], b"").await;
    assert_eq!(body, "0123456789");
    let (parts, _) = h3.with("GET", "/static/a%20b.txt", &[("range", "bytes=50-")], b"").await;
    assert_eq!(parts.status, StatusCode::RANGE_NOT_SATISFIABLE);
    let (parts, body) = h3.request("HEAD", "/static/big.bin", b"").await;
    assert_eq!((parts.headers["content-length"].to_str().unwrap(), body.len()), ("5000000", 0));

    for path in ["/static/../secret.txt", "/static/%2e%2e/secret.txt", "/static/..%2fsecret.txt",
        "/static/link", "/static/.env", "/static/%2fetc/passwd", "/static/a%00", "/static/nothing",
        "/static/", "/staticx"] {
        assert_eq!(h3.request("GET", path, b"").await.0.status, StatusCode::NOT_FOUND, "{path}");
    }
    assert_eq!(h3.request("GET", "/static/sub/", b"").await.1, "index");
    let (parts, _) = h3.request("GET", "/static/sub", b"").await;
    assert_eq!((parts.status, &parts.headers["location"].to_str().unwrap()[..]),
        (StatusCode::PERMANENT_REDIRECT, "/static/sub/"));
    assert_eq!(h3.request("POST", "/static/a", b"").await.0.status, StatusCode::METHOD_NOT_ALLOWED);

    let (parts, body) = h3.request("GET", "/file", b"").await;
    assert_eq!(body, "0123456789");
    assert_eq!(parts.headers["content-disposition"],
        "attachment; filename=\"__.txt\"; filename*=UTF-8''%C3%A9%22%2Etxt");

    // over TCP
    let mut h2 = running.h2().await;
    let response = h2.send_request(request("HEAD", "/static/big.bin", b"")).await.unwrap();
    assert_eq!(response.headers()["content-length"], "5000000");
    assert!(response.into_body().collect().await.unwrap().to_bytes().is_empty());
    let response = h2.send_request(request("GET", "/static/big.bin", b"")).await.unwrap();
    assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), big());
}); }

// ── WebSocket ────────────────────────────────────────────────────────────────────────────

#[test]
fn websocket_broadcast() { run(async {
    let running = Running::new(false);
    let mut clients = Vec::new();
    for _ in 0..5 {
        let mut socket = ws1(&running).await;
        socket.next().await.unwrap().unwrap(); // the greeting: it is already in the room
        clients.push(socket);
    }
    clients[0].send(Message::text("all:news")).await.unwrap();
    for socket in &mut clients {
        assert_eq!(socket.next().await.unwrap().unwrap(), Message::text("news"));
    }
}); }

#[test]
fn websocket_closed_by_the_server() { run(async {
    let running = Running::new(false);
    let mut socket = ws1(&running).await;
    socket.next().await.unwrap().unwrap();
    socket.send(Message::text("close")).await.unwrap();
    let Message::Close(Some(frame)) = socket.next().await.unwrap().unwrap() else { panic!() };
    assert_eq!(u16::from(frame.code), 4001);
    while let Some(Ok(_)) = socket.next().await {}
    running.closed_with(4001).await;
}); }

#[test]
fn websocket_lost() { run(async {
    let running = Running::new(false);
    let mut socket = ws1(&running).await;
    socket.next().await.unwrap().unwrap();
    drop(socket);
    running.closed_with(1006).await;
}); }

#[test]
fn websocket_refuses_a_big_message() { run(async {
    let running = Running::new(false);
    let mut socket = ws1(&running).await;
    socket.next().await.unwrap().unwrap();
    // the header alone announces the size
    let mut frame = vec![0x82, 0xff];
    frame.extend((MAX_MESSAGE as u64 + 1).to_be_bytes());
    frame.extend([0; 4]);
    socket.get_mut().write_all(&frame).await.unwrap();
    let Message::Close(Some(frame)) = socket.next().await.unwrap().unwrap() else { panic!() };
    assert_eq!(u16::from(frame.code), 1009);
    running.closed_with(1009).await;
}); }

// ── Life of the server ───────────────────────────────────────────────────────────────────

#[test]
fn stops_from_a_service() { run(async {
    let running = Running::new(true);
    let mut handle = running.server.clone();
    *STOPPED.lock().unwrap() = &mut handle as *mut Arc<Server> as usize;
    let mut h3 = running.h3().await;
    let request = Request::get("https://localhost/stop").body(()).unwrap();
    let mut stream = h3.send.send_request(request).await.unwrap();
    stream.finish().await.unwrap();
    assert_eq!(stream.recv_response().await.unwrap().status(), StatusCode::OK);
    let chunk = stream.recv_data().await.unwrap().unwrap();
    assert_eq!(chunk.chunk(), b"bye");
    drop(chunk);
    drop((stream, h3));
    drop(running); // joins the thread of `run`
}); }

#[test]
fn stop_says_goodbye_to_websockets() { run(async {
    let running = Running::new(false);
    let mut socket = ws1(&running).await;
    socket.next().await.unwrap().unwrap();
    running.server.stop();
    let Message::Close(Some(frame)) = socket.next().await.unwrap().unwrap() else { panic!() };
    assert_eq!(u16::from(frame.code), 1001);
    while let Some(Ok(_)) = socket.next().await {}
    running.closed_with(1001).await;
}); }

#[test]
fn abi() {
    let open = |host: &str, port, secure, cert: &str, key: &str| unsafe {
        let (host, cert, key) = (c(host), c(cert), c(key));
        http_start_listener(host.as_ptr(), port, secure, cert.as_ptr(), key.as_ptr())
    };
    assert_eq!(size_of::<HttpError>(), 24);

    let first = open("127.0.0.1", 0, 1, "", "");
    assert!(!first.is_error);
    unsafe {
        let port = http_port(first.value);
        assert!(port > 0);
        let again = open("127.0.0.1", port as u16, 1, "", "");
        assert!(again.is_error && again.value.is_null());
        assert!(CStr::from_ptr(again.msg).to_str().unwrap().contains("Can't listen"));

        let service = [echo as *const c_void];
        let set = |method, services, len| {
            http_set_service(first.value, method, c"/".as_ptr(), services, len)
        };
        assert_eq!(set(0, service.as_ptr(), 1), 1);
        assert_eq!(set(2, service.as_ptr(), 1), 0);
        assert_eq!(set(0, service.as_ptr(), 0), 0);
        assert_eq!(set(0, ptr::null(), 1), 0);
        assert_eq!(set(0, [ptr::null()].as_ptr(), 1), 0);

        http_stop(first.value); // before it starts: it returns at once
        assert!(!http_start_handler(first.value).is_error);
        assert!(http_start_handler(first.value).is_error);
        assert!(http_start_handler(ptr::null_mut()).is_error);
    }
    assert!(open("127.0.0.1", 0, 1, "/nothing.pem", "/nothing.key").is_error);
    assert!(open("127.0.0.1", 0, 1, "/nothing.pem", "").is_error);
}

#[test]
fn certificate_files() {
    let made = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let folder = std::env::temp_dir().join(format!("carla-http-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    let file = |name: &str, text: String| {
        let path = folder.join(name);
        std::fs::write(&path, text).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let cert = file("cert.pem", made.cert.pem());
    let key = file("key.pem", made.signing_key.serialize_pem());
    let other = file("other.pem", rcgen::KeyPair::generate().unwrap().serialize_pem());

    let good = Identity::load(&cert, &key).and_then(|identity| identity.build().map(drop));
    let mixed = Identity::load(&cert, &other).and_then(|identity| identity.build().map(drop));
    let empty = Identity::load(&key, &key).map(drop);
    std::fs::remove_dir_all(&folder).unwrap();
    assert_eq!(good, Ok(()));
    assert!(mixed.is_err() && empty.is_err());
}

#[test]
fn fast_services() { run(async {
    let running = Running::new(true);
    let mut h3 = running.h3().await;
    assert_eq!(h3.request("POST", "/fast", b"hi").await.1, "hi");
    // It can't wait for the client: the stream is cut, and the client knows
    let request = Request::get("https://localhost/fast/endless").body(()).unwrap();
    let mut stream = h3.send.send_request(request).await.unwrap();
    stream.finish().await.unwrap();
    // The reset may even arrive before the headers: QUIC drops what it hadn't delivered
    if stream.recv_response().await.is_ok() {
        while let Ok(chunk) = stream.recv_data().await { assert!(chunk.is_some(), "it looked complete"); }
    }
    assert_eq!(h3.request("POST", "/fast", b"hi").await.1, "hi");
}); }

#[test]
fn a_service_saves_the_body() { run(async {
    let running = Running::new(true);
    assert_eq!(running.h3().await.request("POST", "/keep", b"saved").await.1, "1 saved");
}); }

extern "C" fn keep(req: *const HttpReq, wri: *const HttpWri) { unsafe {
    let name = show((*req).path).replace('/', "-");
    let file = std::env::temp_dir().join(format!("carla-http-keep{name}-{}", std::process::id()));
    let path = std::ffi::CString::new(file.to_str().unwrap()).unwrap();
    let saved = http_req_save((*req).ctx, ptr::null(), path.as_ptr());
    let text = std::fs::read_to_string(&file).unwrap_or_default();
    let _ = std::fs::remove_file(&file);
    answer((*wri).ctx, format!("{} {text}", saved as i32));
} }

extern "C" fn nap(req: *const HttpReq, wri: *const HttpWri) { unsafe {
    let id: u64 = show(http_req_query((*req).ctx, c"id".as_ptr())).parse().unwrap();
    http_sleep(200);
    answer((*wri).ctx, format!("{id} true"));
} }

/* More than there are threads: the others wait for their turn, and nobody is lost */
#[test]
fn many_services_wait_at_once() { run(async {
    let running = Running::new(false);
    let start = std::time::Instant::now();
    let mut waiting = Vec::new();
    for connection in 0..20 {
        let io = TokioIo::new(running.tcp().await);
        let (send, driver) = hyper::client::conn::http2::handshake(TokioExecutor::new(), io).await.unwrap();
        tokio::spawn(driver);
        for i in 0..100 {
            let (id, mut send) = (connection * 100 + i, send.clone());
            waiting.push(tokio::spawn(async move {
                let response = send.send_request(request("GET", &format!("/nap?id={id}"), b"")).await.unwrap();
                assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), format!("{id} true"));
            }));
        }
    }
    for one in waiting { one.await.unwrap(); }
    // with 512 threads it is 0.8 s of sleep; one after the other, 400 s
    assert!(start.elapsed() < Duration::from_secs(5), "{:?}", start.elapsed());
}); }

/* A client that leaves can't take with it a service that is half way */
#[test]
fn a_service_ends_without_its_client() { run(async {
    let running = Running::new(false);
    let mut stream = running.tcp().await;
    stream.write_all(b"GET /finishes HTTP/1.1\r\nHost: a\r\n\r\n").await.unwrap();
    while STARTED.load(Ordering::SeqCst) == 0 { tokio::time::sleep(Duration::from_millis(5)).await; }
    drop(stream);
    while FINISHED.load(Ordering::SeqCst) == 0 { tokio::time::sleep(Duration::from_millis(5)).await; }
}); }
static STARTED: AtomicI64 = AtomicI64::new(0);
static FINISHED: AtomicI64 = AtomicI64::new(0);
extern "C" fn finishes(_: *const HttpReq, _: *const HttpWri) {
    STARTED.fetch_add(1, Ordering::SeqCst);
    http_sleep(200);
    FINISHED.fetch_add(1, Ordering::SeqCst);
}

/* Quick, until `?now` asks it to wait in the way that its path says */
extern "C" fn turns(req: *const HttpReq, wri: *const HttpWri) { unsafe {
    if show((*req).query) == "now" {
        match show((*req).path).as_str() {
            "/turns/block" => std::thread::sleep(Duration::from_millis(700)), // nobody is told
            "/turns/sleep" => http_sleep(700),
            _ => {
                assert_eq!(http_res_send((*wri).ctx, b"first".as_ptr(), 5), 1);
                std::thread::sleep(Duration::from_millis(700));
            }
        }
    }
    answer((*wri).ctx, "done".to_owned());
} }

/* A route that was trusted to run with the connections, and then waits in all of them at once */
#[test]
fn a_quick_service_may_become_slow() { run(async {
    let running = Running::new(false);
    let client = async || {
        let io = TokioIo::new(running.tcp().await);
        let (send, driver) = hyper::client::conn::http2::handshake(TokioExecutor::new(), io).await.unwrap();
        tokio::spawn(driver);
        send
    };
    let (mut other, mut quick) = (client().await, client().await);
    for path in ["/turns/block", "/turns/sleep", "/turns/stream"] {
        for _ in 0..200 {
            let response = quick.send_request(request("GET", path, b"")).await.unwrap();
            assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), "done");
        }
        let start = std::time::Instant::now();
        let mut waiting = Vec::new();
        for _ in 0..40 {
            let mut send = client().await;
            waiting.push(tokio::spawn(async move {
                let mut response = send.send_request(request("GET", &format!("{path}?now"), b"")).await.unwrap();
                let first = response.body_mut().frame().await.unwrap().unwrap().into_data().unwrap();
                let time = start.elapsed();
                response.into_body().collect().await.unwrap();
                (first, time)
            }));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        for _ in 0..20 {
            // without a body: the client would wait 40 ms for the ACK of the headers
            let response = other.send_request(request("GET", "/users/7", b"")).await.unwrap();
            assert_eq!(response.status(), 200);
        }
        assert!(start.elapsed() < Duration::from_millis(500), "{path} stopped the others: {:?}", start.elapsed());
        for one in waiting {
            let (first, time) = one.await.unwrap();
            // the ones that wait do it together, and a stream starts before it ends
            assert!(time < Duration::from_millis(if first == "first" { 500 } else { 1600 }), "{path}: {time:?}");
            assert_eq!(first, if path == "/turns/stream" { "first" } else { "done" });
        }
    }
}); }
