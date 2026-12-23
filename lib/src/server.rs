//! The transports: HTTP/3 over QUIC, and HTTP/2 and HTTP/1.1 over TCP, on the same port.

use std::{
    collections::HashMap,
    convert::Infallible,
    net::{SocketAddr, TcpListener, ToSocketAddrs, UdpSocket},
    sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}},
    time::Duration,
};

use arc_swap::ArcSwap;
use bytes::{Buf, Bytes};
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, header};
use http_body_util::BodyExt;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use h3::error::Code;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    sync::{mpsc, oneshot, watch},
    time::{sleep, timeout},
};
use tokio_rustls::TlsAcceptor;
use tokio_util::task::TaskTracker;

use crate::{
    exchange::{Body, Exchange, Incoming},
    files::Folder,
    methods,
    pace::{Seats, without_blocking},
    reply::{Reply, ReplyBody},
    router::{Found, Params, Router, Target},
    tls::{Identity, Tls},
    websocket::{self, WsRoute},
};

type SendH3 = h3::server::RequestStream<h3_quinn::SendStream<Bytes>, Bytes>;
type ReceiveH3 = h3::server::RequestStream<h3_quinn::RecvStream, Bytes>;

/* Of a body that is read whole; `max_body` changes it */
const MAX_BODY: usize = 16 * 1024 * 1024;
const MAX_HEADERS: u32 = 64 * 1024;
/* To say something: the TLS handshake, the headers, the next piece of a body */
const PATIENCE: Duration = Duration::from_secs(10);
const BODY_PATIENCE: Duration = Duration::from_secs(30);
const IDLE_CHECK: Duration = Duration::from_secs(20);
/* For what is running when the server stops */
const FAREWELL: Duration = Duration::from_secs(5);

struct Sockets {
    tcp: TcpListener,
    udp: Option<UdpSocket>,
}

#[derive(Clone, Default)]
struct Tables {
    router: Router,
    websockets: HashMap<String, WsRoute>,
    /* With the prefix of the URL */
    folders: Vec<(String, Folder)>,
}

pub struct Server {
    pub addr: SocketAddr,
    sockets: Mutex<Option<Sockets>>,
    tls: Option<Tls>,
    /* Tells the clients of TCP that the port also speaks HTTP/3 */
    alt_svc: Option<HeaderValue>,
    /* Read by every request, without a lock: a change makes another one */
    tables: ArcSwap<Tables>,
    changing: Mutex<()>,
    max_body: AtomicUsize,
    stop: watch::Sender<bool>,
    tasks: TaskTracker,
    seats: &'static Seats,
}

/* Who answers a request */
enum Answer {
    Services(Target, Params),
    Folder(Folder, String),
}

type Pieces = mpsc::Sender<Option<Bytes>>;

fn plain(status: StatusCode) -> Response<Reply> {
    let mut response = Response::new(Reply::Full(Bytes::new()));
    *response.status_mut() = status;
    response
}

fn bind(host: &str, port: u16, quic: bool) -> Result<Sockets, String> {
    let fail = |error: std::io::Error| format!("Can't listen on {host}:{port}: {error}");
    let addrs: Vec<_> = (host, port).to_socket_addrs().map_err(fail)?.collect();

    // Port 0 gives any free one of TCP, which may be taken in UDP
    let mut attempts = if port == 0 { 16 } else { 1 };
    loop {
        attempts -= 1;
        let tcp = TcpListener::bind(&addrs[..]).map_err(fail)?;
        tcp.set_nonblocking(true).map_err(fail)?;
        if !quic { return Ok(Sockets { tcp, udp: None }); }

        match UdpSocket::bind(tcp.local_addr().map_err(fail)?) {
            Ok(udp) => return Ok(Sockets { tcp, udp: Some(udp) }),
            Err(error) if attempts == 0 => return Err(fail(error)),
            Err(_) => {}
        }
    }
}

impl Server {
    pub fn open(host: &str, port: u16, identity: Option<Identity>) -> Result<Arc<Self>, String> {
        let tls = identity.map(|identity| identity.build()).transpose()?;
        let sockets = bind(host, port, tls.is_some())?;
        let addr = sockets.tcp.local_addr().map_err(|error| error.to_string())?;
        let alt_svc = tls.as_ref().and_then(|_| {
            HeaderValue::from_str(&format!("h3=\":{}\"; ma=86400", addr.port())).ok()
        });

        Ok(Arc::new(Self {
            addr,
            sockets: Mutex::new(Some(sockets)),
            tls,
            alt_svc,
            tables: ArcSwap::default(),
            changing: Mutex::new(()),
            max_body: AtomicUsize::new(MAX_BODY),
            stop: watch::channel(false).0,
            tasks: TaskTracker::new(),
            seats: Box::leak(Box::default()),
        }))
    }

    fn change<T>(&self, change: impl FnOnce(&mut Tables) -> T) -> T {
        let _one = self.changing.lock().unwrap();
        let mut tables = Tables::clone(&self.tables.load());
        let result = change(&mut tables);
        self.tables.store(Arc::new(tables));
        result
    }

    pub fn add_route(&self, method: methods::Method, path: &str, target: Target) -> bool {
        self.change(|tables| tables.router.add(method, path, target))
    }

    pub fn add_folder(&self, prefix: &str, folder: Folder) {
        let prefix = prefix.trim_end_matches('/').to_owned();
        self.change(|tables| {
            tables.folders.retain(|(known, _)| *known != prefix);
            tables.folders.push((prefix, folder));
            // The longest first: it is the most specific
            tables.folders.sort_by_key(|(prefix, _)| std::cmp::Reverse(prefix.len()));
        });
    }

    pub fn set_max_body(&self, size: usize) {
        self.max_body.store(size, Ordering::Relaxed);
    }

    pub fn add_websocket(&self, path: &str, route: WsRoute) {
        self.change(|tables| tables.websockets.insert(path.to_owned(), route));
    }

    pub fn stop(&self) {
        self.stop.send_replace(true);
    }

    /* Tells the WebSockets of this server from the ones of others in the process */
    fn owner(&self) -> usize {
        self as *const Self as usize
    }

    /// Serves until `stop`. When it returns, no thread of the server is left.
    pub fn run(self: &Arc<Self>) -> Result<(), String> {
        let sockets = self.sockets.lock().unwrap().take()
            .ok_or("The server has already been started")?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("carla-http")
            .build()
            .map_err(|error| error.to_string())?;
        self.seats.open(&runtime);
        let result = runtime.block_on(self.clone().serve(sockets));
        self.seats.close();
        runtime.shutdown_timeout(FAREWELL);
        result
    }

    async fn serve(self: Arc<Self>, sockets: Sockets) -> Result<(), String> {
        let tcp = tokio::net::TcpListener::from_std(sockets.tcp).map_err(|error| error.to_string())?;
        let quic = match (sockets.udp, &self.tls) {
            (Some(udp), Some(tls)) => Some(quinn::Endpoint::new(
                quinn::EndpointConfig::default(),
                Some(tls.quic.clone()),
                udp,
                Arc::new(quinn::TokioRuntime),
            ).map_err(|error| error.to_string())?),
            _ => None,
        };

        let mut stop = self.stop.subscribe();
        tokio::select! {
            _ = stopped(&mut stop) => {}
            _ = self.clone().accept_tcp(tcp) => {}
            _ = self.clone().accept_quic(quic.clone()) => {}
        }

        websocket::close_all(self.owner());
        self.tasks.close();
        let _ = timeout(FAREWELL, self.tasks.wait()).await;
        if let Some(quic) = quic {
            quic.close(quinn::VarInt::from_u32(0x100), b""); // H3_NO_ERROR
            let _ = timeout(Duration::from_secs(1), quic.wait_idle()).await;
        }
        Ok(())
    }

    // ── TCP ──────────────────────────────────────────────────────────────────────────────

    async fn accept_tcp(self: Arc<Self>, listener: tokio::net::TcpListener) {
        let acceptor = self.tls.as_ref().map(|tls| TlsAcceptor::from(tls.tcp.clone()));
        loop {
            let stream = match listener.accept().await {
                Ok((stream, _)) => stream,
                Err(error) => {
                    // e.g. no file descriptors left: the next one would fail right away
                    eprintln!("[HTTP] Accept error: {error}");
                    sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            let _ = stream.set_nodelay(true);
            let (server, acceptor) = (self.clone(), acceptor.clone());
            self.tasks.spawn(async move {
                match acceptor {
                    Some(acceptor) => {
                        let Ok(Ok(stream)) = timeout(PATIENCE, acceptor.accept(stream)).await
                        else { return };
                        let h2 = stream.get_ref().1.alpn_protocol() == Some(b"h2");
                        server.serve_tcp(stream, h2).await;
                    }
                    None => {
                        let Ok(Some(h2)) = timeout(PATIENCE, speaks_h2(&stream)).await
                        else { return };
                        server.serve_tcp(stream, h2).await;
                    }
                }
            });
        }
    }

    async fn serve_tcp<S>(self: Arc<Self>, stream: S, h2: bool)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let mut stop = self.stop.subscribe();
        // Each request counts who uses this, and not the server: that one is in all the processors.
        // The bool: it was already told about HTTP/3, which it remembers.
        let client = Arc::new((self.clone(), AtomicBool::new(false)));
        let service = service_fn(move |request| {
            let client = client.clone();
            async move {
                let (server, told) = &*client;
                Ok::<_, Infallible>(server.answer_tcp(request, told).await)
            }
        });
        let io = TokioIo::new(stream);

        // An error here is only a client that went away or broke the protocol
        macro_rules! drive { ($connection:expr) => {{
            let mut connection = std::pin::pin!($connection);
            tokio::select! {
                _ = connection.as_mut() => {}
                _ = stopped(&mut stop) => {
                    connection.as_mut().graceful_shutdown();
                    let _ = connection.await;
                }
            }
        }} }

        if h2 {
            let mut builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
            builder.timer(TokioTimer::new())
                .enable_connect_protocol()
                .max_header_list_size(MAX_HEADERS)
                .keep_alive_interval(Duration::from_secs(20));
            drive!(builder.serve_connection(io, service));
        } else {
            let mut builder = hyper::server::conn::http1::Builder::new();
            builder.timer(TokioTimer::new()).header_read_timeout(PATIENCE).pipeline_flush(true);
            drive!(builder.serve_connection(io, service).with_upgrades());
        }
    }

    async fn answer_tcp(&self, mut request: Request<hyper::body::Incoming>, told: &AtomicBool)
        -> Response<ReplyBody>
    {
        let tunnel = request.extensions().get::<hyper::ext::Protocol>()
            .is_some_and(|protocol| protocol.as_str() == "websocket");
        let handshake = Handshake::of(&request, tunnel);

        let route = match handshake {
            Handshake::None => None,
            _ => self.websocket(request.uri().path()),
        };
        let mut response = match (handshake, route) {
            (Handshake::Invalid, Some(_)) => plain(StatusCode::BAD_REQUEST),
            (Handshake::Valid(accept), Some(route)) => {
                let upgrade = hyper::upgrade::on(&mut request);
                let (owner, headers) = (self.owner(), std::mem::take(request.headers_mut()));
                self.tasks.spawn(async move {
                    if let Ok(stream) = upgrade.await {
                        websocket::session(TokioIo::new(stream), route, owner, headers).await;
                    }
                });
                accept
            }
            _ => {
                let (parts, body) = request.into_parts();
                let limit = self.max_body.load(Ordering::Relaxed);
                let answer = self.find(&parts.method, parts.uri.path());
                let body = match &answer {
                    Ok(Answer::Services(target, _)) if target.streaming => {
                        let (pieces, receiver) = mpsc::channel(4);
                        self.tasks.spawn(feed_tcp(body, pieces));
                        Ok(Body::Pieces(receiver))
                    }
                    Ok(Answer::Services(..)) => read_body(body, limit).await.map(Body::Whole),
                    _ => Ok(Body::Whole(Vec::new())),
                };
                match (answer, body) {
                    (Err(response), _) => complete(response, &parts.method),
                    (_, Err(status)) => complete(plain(status), &parts.method),
                    (Ok(answer), Ok(body)) => self.dispatch(answer, parts, body).await,
                }
            }
        };

        if let Some(alt_svc) = &self.alt_svc && !told.load(Ordering::Relaxed) {
            told.store(true, Ordering::Relaxed);
            response.headers_mut().insert(header::ALT_SVC, alt_svc.clone());
        }
        response.map(Reply::into_body)
    }

    // ── QUIC ─────────────────────────────────────────────────────────────────────────────

    async fn accept_quic(self: Arc<Self>, endpoint: Option<quinn::Endpoint>) {
        let Some(endpoint) = endpoint else { return std::future::pending().await };
        while let Some(incoming) = endpoint.accept().await {
            let server = self.clone();
            self.tasks.spawn(async move {
                if let Ok(Ok(connection)) = timeout(PATIENCE, incoming).await {
                    server.serve_h3(connection).await;
                }
            });
        }
    }

    async fn serve_h3(self: Arc<Self>, quic: quinn::Connection) {
        let mut stop = self.stop.subscribe();
        let Ok(mut connection) = h3::server::builder()
            .enable_extended_connect(true)
            .max_field_section_size(MAX_HEADERS as u64)
            .build::<_, Bytes>(h3_quinn::Connection::new(quic.clone()))
            .await
        else { return };

        // QUIC is kept alive for the streams that have nothing to say for a while, so who
        // leaves a connection open without using it is noticed here
        let active = Arc::new(self);
        let mut idle = 0;
        let mut clock = tokio::time::interval(IDLE_CHECK);

        let mut stopping = false;
        loop {
            let resolver = tokio::select! {
                _ = clock.tick() => {
                    idle = if Arc::strong_count(&active) == 1 { idle + 1 } else { 0 };
                    if idle > 3 { break; }
                    continue;
                }
                accepted = connection.accept() => match accepted {
                    Ok(Some(resolver)) => resolver,
                    Ok(None) | Err(_) => break,
                },
                _ = stopped(&mut stop), if !stopping => {
                    stopping = true;
                    if connection.shutdown(0).await.is_err() { break; }
                    continue;
                }
            };
            idle = 0;
            let server = active.clone();
            active.tasks.spawn(async move {
                if let Ok(Ok((request, stream))) = timeout(PATIENCE, resolver.resolve_request()).await {
                    server.answer_h3(request, stream).await;
                }
            });
        }
        // Dropping `connection` closes it, together with what it hasn't delivered yet
        let _ = timeout(Duration::from_secs(1), quic.closed()).await;
    }

    async fn answer_h3(
        &self,
        mut request: Request<()>,
        mut stream: h3::server::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    ) {
        let tunnel = request.extensions().get::<h3::ext::Protocol>()
            == Some(&h3::ext::Protocol::WEBSOCKET);
        if tunnel && let Some(route) = self.websocket(request.uri().path()) {
            let Handshake::Valid(accept) = Handshake::of(&request, true) else {
                let _ = stream.send_response(plain(StatusCode::BAD_REQUEST).map(drop)).await;
                let _ = stream.finish().await;
                return;
            };
            if stream.send_response(accept.map(drop)).await.is_err() { return; }
            return self.tunnel_h3(stream, route, request.into_parts().0.headers).await;
        }

        *request.version_mut() = http::Version::HTTP_3;
        let (parts, _) = request.into_parts();
        let method = parts.method.clone();
        let (mut send, mut receive) = stream.split();
        let mut unread = true;

        let response = match self.find(&parts.method, parts.uri.path()) {
            Err(response) => complete(response, &method),
            Ok(Answer::Services(target, params)) if target.streaming => {
                let (pieces, receiver) = mpsc::channel(4);
                self.tasks.spawn(feed_h3(receive, pieces));
                let answer = Answer::Services(target, params);
                let response = self.dispatch(answer, parts, Body::Pieces(receiver)).await;
                return send_h3(&mut send, response).await;
            }
            Ok(answer) => {
                let limit = self.max_body.load(Ordering::Relaxed);
                match read_h3(&mut receive, &parts.headers, limit).await {
                    Ok(body) => {
                        unread = false;
                        self.dispatch(answer, parts, Body::Whole(body)).await
                    }
                    Err(Some(status)) => complete(plain(status), &method),
                    Err(None) => return,
                }
            }
        };
        send_h3(&mut send, response).await;
        if unread { receive.stop_sending(Code::H3_NO_ERROR); }
    }

    /* The DATA frames of the stream are the bytes of the WebSocket (RFC 9220) */
    async fn tunnel_h3(
        &self,
        stream: h3::server::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
        route: WsRoute,
        headers: HeaderMap,
    ) {
        let (mut send, mut receive) = stream.split();
        let (near, far) = tokio::io::duplex(64 * 1024);
        let (mut outgoing, mut incoming) = tokio::io::split(far);

        let receiving = async move {
            while let Ok(Some(mut chunk)) = receive.recv_data().await {
                if incoming.write_all_buf(&mut chunk).await.is_err() { break; }
            }
            let _ = incoming.shutdown().await;
        };
        let sending = async move {
            let mut buffer = bytes::BytesMut::with_capacity(16 * 1024);
            while let Ok(1..) = outgoing.read_buf(&mut buffer).await {
                if send.send_data(buffer.split().freeze()).await.is_err() { return; }
                buffer.reserve(16 * 1024);
            }
            let _ = send.finish().await;
        };
        let session = websocket::session(near, route, self.owner(), headers);

        // The session ends by itself and drops `near`, which ends `sending`. `receiving`
        // could wait forever for a client that doesn't close its side.
        tokio::select! {
            _ = async { tokio::join!(session, sending) } => {}
            _ = async { receiving.await; std::future::pending::<()>().await } => {}
        }
    }

    // ── Common ───────────────────────────────────────────────────────────────────────────

    fn websocket(&self, path: &str) -> Option<WsRoute> {
        self.tables.load().websockets.get(path).cloned()
    }

    /// Before the body is read: nobody needs the one of a request that is refused.
    fn find(&self, method: &Method, path: &str) -> Result<Answer, Response<Reply>> {
        let tables = self.tables.load();
        match tables.router.find(method.as_str(), path) {
            Found::Target(target, params) => return Ok(Answer::Services(target, params)),
            Found::NotAllowed(allow) => {
                let mut response = plain(StatusCode::METHOD_NOT_ALLOWED);
                if let Ok(allow) = HeaderValue::from_str(&allow.join(", ")) {
                    response.headers_mut().insert(header::ALLOW, allow);
                }
                return Err(response);
            }
            Found::Nothing => {}
        }
        if tables.websockets.contains_key(path) {
            let mut response = plain(StatusCode::UPGRADE_REQUIRED);
            response.headers_mut()
                .insert(header::SEC_WEBSOCKET_VERSION, HeaderValue::from_static("13"));
            return Err(response);
        }
        tables.folders.iter()
            .find_map(|(prefix, folder)| {
                let rest = path.strip_prefix(prefix.as_str())?;
                (rest.is_empty() || rest.starts_with('/'))
                    .then(|| Answer::Folder(folder.clone(), rest.to_owned()))
            })
            .ok_or_else(|| plain(StatusCode::NOT_FOUND))
    }

    /// Runs who answers, which is synchronous. A fast service runs here, and the others in a
    /// thread, or in a task when they have shown that they are quick.
    async fn dispatch(&self, answer: Answer, parts: http::request::Parts, body: Body) -> Response<Reply> {
        let method = parts.method.clone();
        let secure = self.tls.is_some();
        let response = match answer {
            Answer::Services(target, params) => {
                let request = Incoming {
                    method: parts.method,
                    uri: parts.uri,
                    version: parts.version,
                    headers: parts.headers,
                    body,
                    params,
                    secure,
                };
                let Target { services, fast, streaming, pace } = target;
                if fast {
                    let response = without_blocking(|| Exchange::run(services, request, None));
                    return complete(response.unwrap_or_else(|| plain(StatusCode::INTERNAL_SERVER_ERROR)), &method);
                }
                let (sender, response) = oneshot::channel();
                let run = move || { Exchange::run(services, request, Some(sender)); };
                // Who streams the body waits for the client
                if streaming { tokio::task::spawn_blocking(run); }
                else if pace.trusted() && self.seats.take() {
                    let seats = self.seats;
                    tokio::spawn(async move { pace.in_place(seats, run); });
                } else { tokio::task::spawn_blocking(move || pace.in_thread(run)); }
                response
            }
            Answer::Folder(folder, rest) => {
                let (sender, response) = oneshot::channel();
                tokio::task::spawn_blocking(move || sender.send(
                    folder.respond(&parts.method, parts.uri.path(), &rest, &parts.headers)));
                response
            }
        };
        let response = response.await
            .unwrap_or_else(|_| plain(StatusCode::INTERNAL_SERVER_ERROR));
        complete(response, &method)
    }
}

/* The length, and no body where there can't be one */
fn complete(mut response: Response<Reply>, method: &Method) -> Response<Reply> {
    let bodiless = matches!(response.status(), StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED);
    if !bodiless && let Some(size) = response.body().size() {
        response.headers_mut().insert(header::CONTENT_LENGTH, size.into());
    }
    if bodiless || method == Method::HEAD { *response.body_mut() = Reply::Full(Bytes::new()); }
    response
}

async fn send_h3(stream: &mut SendH3, response: Response<Reply>) {
    let (parts, mut reply) = response.into_parts();
    if stream.send_response(Response::from_parts(parts, ())).await.is_err() { return; }
    while let Some(piece) = reply.next().await {
        let Ok(piece) = piece else {
            // The client has to know that this isn't the end
            return stream.stop_stream(Code::H3_INTERNAL_ERROR);
        };
        if stream.send_data(piece).await.is_err() { return; }
    }
    let _ = stream.finish().await;
}

/* An error without a status is a client that went away */
async fn read_h3(
    stream: &mut ReceiveH3, headers: &HeaderMap, limit: usize,
) -> Result<Vec<u8>, Option<StatusCode>> {
    let announced = headers.get(header::CONTENT_LENGTH)
        .and_then(|size| size.to_str().ok()?.parse::<usize>().ok());
    if announced.is_some_and(|size| size > limit) { return Err(Some(StatusCode::PAYLOAD_TOO_LARGE)); }

    let mut body = Vec::new();
    loop {
        match timeout(BODY_PATIENCE, stream.recv_data()).await {
            Err(_) => return Err(Some(StatusCode::REQUEST_TIMEOUT)),
            Ok(Err(_)) => return Err(None),
            Ok(Ok(None)) => return Ok(body),
            Ok(Ok(Some(mut chunk))) => {
                let size = chunk.remaining();
                if body.len() + size > limit { return Err(Some(StatusCode::PAYLOAD_TOO_LARGE)); }
                body.extend_from_slice(&chunk.copy_to_bytes(size));
            }
        }
    }
}

/* The body goes to the service as it reads it: the client waits for a slow one */
async fn feed_h3(mut stream: ReceiveH3, pieces: Pieces) {
    loop {
        let piece = match timeout(BODY_PATIENCE, stream.recv_data()).await {
            Ok(Ok(Some(mut chunk))) => { let size = chunk.remaining(); Some(chunk.copy_to_bytes(size)) }
            Ok(Ok(None)) => None,
            _ => return,
        };
        let last = piece.is_none();
        if pieces.send(piece).await.is_err() {
            // The service didn't want the rest
            if !last { stream.stop_sending(Code::H3_NO_ERROR); }
            return;
        }
        if last { return; }
    }
}

async fn feed_tcp(mut body: hyper::body::Incoming, pieces: Pieces) {
    loop {
        let piece = match timeout(BODY_PATIENCE, body.frame()).await {
            Ok(Some(Ok(frame))) => match frame.into_data() {
                Ok(data) => Some(data),
                Err(_) => continue, // trailers
            },
            Ok(None) => None,
            _ => return,
        };
        let last = piece.is_none();
        if pieces.send(piece).await.is_err() || last { return; }
    }
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    // The guard that `wait_for` gives can't be held across an await
    let _ = stop.wait_for(|stop| *stop).await.map(drop);
}

/* Without TLS there is no ALPN: HTTP/2 is told by its preface, "PRI * HTTP/2.0" */
async fn speaks_h2(stream: &TcpStream) -> Option<bool> {
    let mut start = [0u8; 4];
    loop {
        match stream.peek(&mut start).await {
            Ok(0) | Err(_) => return None,
            Ok(4) => return Some(&start == b"PRI "),
            Ok(_) => sleep(Duration::from_millis(5)).await,
        }
    }
}

async fn read_body(mut body: hyper::body::Incoming, limit: usize) -> Result<Vec<u8>, StatusCode> {
    let mut data = Vec::new();
    loop {
        let frame = match timeout(BODY_PATIENCE, body.frame()).await {
            Err(_) => return Err(StatusCode::REQUEST_TIMEOUT),
            Ok(None) => return Ok(data),
            Ok(Some(frame)) => frame.map_err(|_| StatusCode::BAD_REQUEST)?,
        };
        if let Some(chunk) = frame.data_ref() {
            if data.len() + chunk.len() > limit { return Err(StatusCode::PAYLOAD_TOO_LARGE); }
            data.extend_from_slice(chunk);
        }
    }
}

enum Handshake {
    /* Not a WebSocket */
    None,
    Invalid,
    /* With the response that accepts it */
    Valid(Response<Reply>),
}

impl Handshake {
    /// `tunnel`: it came as a CONNECT with `:protocol = websocket`, as in HTTP/2 and HTTP/3.
    fn of<B>(request: &Request<B>, tunnel: bool) -> Self {
        let headers = request.headers();
        let has = |name: header::HeaderName, token: &str| headers.get_all(name).iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(','))
            .any(|value| value.trim().eq_ignore_ascii_case(token));

        if !tunnel && !(request.method() == Method::GET
            && has(header::CONNECTION, "upgrade") && has(header::UPGRADE, "websocket"))
        { return Self::None; }
        if !has(header::SEC_WEBSOCKET_VERSION, "13") { return Self::Invalid; }
        if tunnel { return Self::Valid(plain(StatusCode::OK)); }

        let Some(key) = headers.get(header::SEC_WEBSOCKET_KEY) else { return Self::Invalid };
        let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(key.as_bytes());
        let Ok(accept) = HeaderValue::from_str(&accept) else { return Self::Invalid };

        let mut response = plain(StatusCode::SWITCHING_PROTOCOLS);
        let headers = response.headers_mut();
        headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
        headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        headers.insert(header::SEC_WEBSOCKET_ACCEPT, accept);
        Self::Valid(response)
    }
}
