//! WebSocket (RFC 6455) over whatever carried the handshake: an upgrade of HTTP/1.1, or a
//! CONNECT stream of HTTP/2 (RFC 8441) or HTTP/3 (RFC 9220).

use std::{
    collections::HashMap,
    ffi::{c_char, c_void},
    sync::{
        Arc, LazyLock, Mutex, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::HeaderMap;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{Notify, mpsc},
    time::{Instant, MissedTickBehavior, interval_at, sleep_until, timeout},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Error, Message, Utf8Bytes,
        protocol::{CloseFrame, Role, WebSocketConfig, frame::coding::CloseCode},
    },
};

use crate::{exchange::Loans, pace::{can_block, waking}};

pub const MAX_MESSAGE: usize = 16 * 1024 * 1024;
/* Messages waiting for a client before `send` waits and `broadcast` gives up on it */
const QUEUE: usize = 256;
const PING_EVERY: Duration = Duration::from_secs(20);
/* Without even a pong */
const SILENCE: Duration = Duration::from_secs(60);
const WRITE_LIMIT: Duration = Duration::from_secs(30);
const CLOSE_LIMIT: Duration = Duration::from_secs(5);

const NO_STATUS: u16 = 1005;
const ABNORMAL: u16 = 1006;

/* `ws_conn` in websocket.h.crl. Only numbers: a copy that outlives the connection is harmless. */
#[repr(C)]
pub struct WsConn {
    pub id: u64,
    pub room: u64,
}

/* `ws_msg` in websocket.h.crl */
#[repr(C)]
pub struct WsMsg {
    /* NUL-terminated */
    pub data: *const c_char,
    pub size: usize,
    pub binary: bool,
}

/* `ws_handlers` in websocket.h.crl: the tuple and the functions that make it a WebSocket */
#[repr(C)]
#[derive(Clone, Copy)]
pub struct WsHandlers {
    pub state: *const c_void,
    pub size: usize,
    pub on_open: Option<extern "C" fn(*mut c_void, *const WsConn)>,
    pub on_message: Option<extern "C" fn(*mut c_void, *const WsConn, *const WsMsg)>,
    pub on_close: Option<extern "C" fn(*mut c_void, *const WsConn, i64)>,
}

#[derive(Clone)]
pub struct WsRoute {
    room: u64,
    /* The tuple as it was when the route was added; every connection starts with a copy */
    template: State,
    on_open: Option<extern "C" fn(*mut c_void, *const WsConn)>,
    on_message: Option<extern "C" fn(*mut c_void, *const WsConn, *const WsMsg)>,
    on_close: Option<extern "C" fn(*mut c_void, *const WsConn, i64)>,
}

/* The bytes of a Carla tuple, aligned to 16 */
#[derive(Clone)]
struct State(Box<[u128]>);

impl State {
    fn ptr(&mut self) -> *mut c_void {
        self.0.as_mut_ptr() as *mut c_void
    }
}

struct Peer {
    owner: usize,
    room: u64,
    queue: mpsc::Sender<Message>,
    kill: Arc<Notify>,
    headers: HeaderMap,
    loans: Mutex<Loans>,
}

static NEXT: AtomicU64 = AtomicU64::new(1);
static PEERS: LazyLock<RwLock<HashMap<u64, Arc<Peer>>>> = LazyLock::new(Default::default);

fn next_id() -> u64 {
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn peer(id: u64) -> Option<Arc<Peer>> {
    PEERS.read().unwrap().get(&id).cloned()
}

impl WsRoute {
    /// # Safety
    /// `state` points to `size` readable bytes, or `size` is 0.
    pub unsafe fn new(handlers: &WsHandlers) -> Self {
        let mut template = State(vec![0u128; handlers.size.div_ceil(16)].into_boxed_slice());
        if !handlers.state.is_null() {
            unsafe {
                std::ptr::copy_nonoverlapping(
                    handlers.state as *const u8, template.ptr() as *mut u8, handlers.size);
            }
        }
        Self {
            room: next_id(),
            template,
            on_open: handlers.on_open,
            on_message: handlers.on_message,
            on_close: handlers.on_close,
        }
    }
}

fn message(data: &[u8], binary: bool) -> Option<Message> {
    if data.len() > MAX_MESSAGE { return None; }
    if binary { return Some(Message::Binary(Bytes::copy_from_slice(data))); }
    // the text of a WebSocket has to be UTF-8: a browser closes the connection otherwise
    std::str::from_utf8(data).ok().map(|text| Message::Text(Utf8Bytes::from(text)))
}

fn queue(peer: &Peer, message: Message) -> bool {
    let message = match waking(|| peer.queue.try_send(message)) {
        Ok(()) => return true,
        Err(mpsc::error::TrySendError::Closed(_)) => return false,
        Err(mpsc::error::TrySendError::Full(message)) => message,
    };
    // `blocking_send` refuses to run in a thread that was of the connections
    can_block() && tokio::task::block_in_place(|| peer.queue.blocking_send(message).is_ok())
}

/// Waits when the client is slow, unless it is a fast service that sends.
pub fn send(id: u64, data: &[u8], binary: bool) -> bool {
    let (Some(peer), Some(message)) = (peer(id), message(data, binary)) else { return false };
    queue(&peer, message)
}

/// To everybody in the room but `except`, without waiting: who can't keep up is disconnected.
pub fn broadcast(room: u64, except: u64, data: &[u8], binary: bool) -> usize {
    let Some(message) = message(data, binary) else { return 0 };
    let peers = PEERS.read().unwrap();
    let mut sent = 0;
    waking(|| for (id, peer) in peers.iter() {
        if peer.room != room || *id == except { continue; }
        match peer.queue.try_send(message.clone()) {
            Ok(()) => sent += 1,
            Err(mpsc::error::TrySendError::Full(_)) => peer.kill.notify_one(),
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    });
    sent
}

pub fn close(id: u64, code: u16) -> bool {
    let Some(peer) = peer(id) else { return false };
    // 1005 and 1006 never travel
    if !CloseCode::from(code).is_allowed() { return false; }
    queue(&peer, close_message(code))
}

pub fn header(id: u64, name: *const c_char) -> *const c_char {
    let Some(peer) = peer(id) else { return std::ptr::null() };
    peer.loans.lock().unwrap().header(&peer.headers, name)
}

/// The server is stopping: its clients are told so.
pub fn close_all(owner: usize) {
    for peer in PEERS.read().unwrap().values().filter(|peer| peer.owner == owner) {
        if peer.queue.try_send(close_message(CloseCode::Away.into())).is_err() {
            peer.kill.notify_one();
        }
    }
}

fn close_message(code: u16) -> Message {
    Message::Close(Some(CloseFrame { code: code.into(), reason: Utf8Bytes::default() }))
}

/* Runs a function of Carla out of the async threads, one at a time for each connection */
async fn call(mut state: State, run: impl FnOnce(*mut c_void) + Send + 'static) -> State {
    tokio::task::spawn_blocking(move || {
        run(state.ptr());
        state
    }).await.expect("a WebSocket handler panicked")
}

/// The whole life of a connection, after the handshake.
pub async fn session<S>(io: S, route: WsRoute, owner: usize, headers: HeaderMap)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let config = WebSocketConfig::default()
        .read_buffer_size(16 * 1024)
        .write_buffer_size(0)
        .max_message_size(Some(MAX_MESSAGE))
        .max_frame_size(Some(MAX_MESSAGE));
    let socket = WebSocketStream::from_raw_socket(io, Role::Server, Some(config)).await;
    let (mut sink, mut stream) = socket.split();

    let id = next_id();
    let room = route.room;
    let (queue, mut waiting) = mpsc::channel::<Message>(QUEUE);
    let kill = Arc::new(Notify::new());
    let peer = Arc::new(Peer {
        owner,
        room,
        queue: queue.clone(),
        kill: kill.clone(),
        headers,
        loans: Mutex::default(),
    });
    PEERS.write().unwrap().insert(id, peer.clone());

    // Gives the code that it closed the connection with, if it was this side that did it
    let mut writer = tokio::spawn(async move {
        let mut ping = interval_at(Instant::now() + PING_EVERY, PING_EVERY);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let message = tokio::select! {
                biased;
                _ = kill.notified() => return None,
                message = waiting.recv() => match message {
                    Some(message) => message,
                    None => return None,
                },
                _ = ping.tick() => Message::Ping(Bytes::new()),
            };
            let closing = match &message {
                Message::Close(frame) => Some(frame.as_ref().map_or(NO_STATUS, |f| f.code.into())),
                _ => None,
            };
            let sent = tokio::select! {
                _ = kill.notified() => return None,
                sent = timeout(WRITE_LIMIT, sink.send(message)) => sent,
            };
            if !matches!(sent, Ok(Ok(()))) { return None; }
            if closing.is_some() { return closing; }
        }
    });

    let mut state = route.template.clone();
    if let Some(on_open) = route.on_open {
        state = call(state, move |ptr| on_open(ptr, &WsConn { id, room })).await;
    }

    let mut code = None;
    let mut writing = true;
    let mut deadline = Instant::now() + SILENCE;
    loop {
        let received = tokio::select! {
            received = stream.next() => received,
            closed = &mut writer, if writing => {
                writing = false;
                let Ok(Some(sent)) = closed else { break };
                // The client still has to answer the close
                code = Some(sent);
                deadline = Instant::now() + CLOSE_LIMIT;
                continue;
            }
            _ = sleep_until(deadline) => break,
        };

        let (data, binary) = match received {
            Some(Ok(Message::Text(text))) => (Bytes::from(text), false),
            Some(Ok(Message::Binary(data))) => (data, true),
            Some(Ok(Message::Close(frame))) => {
                // The next read sends the answer, and ends
                code = code.or(Some(frame.map_or(NO_STATUS, |frame| frame.code.into())));
                deadline = Instant::now() + CLOSE_LIMIT;
                continue;
            }
            Some(Ok(_)) => {
                if writing { deadline = Instant::now() + SILENCE; }
                continue;
            }
            Some(Err(error)) => {
                let reason = match error {
                    Error::Capacity(_) => Some(CloseCode::Size),
                    Error::Utf8(_) => Some(CloseCode::Invalid),
                    Error::Protocol(
                        tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake,
                    ) => None,
                    Error::Protocol(_) => Some(CloseCode::Protocol),
                    _ => None,
                };
                if let (Some(reason), None) = (reason, code) {
                    code = Some(reason.into());
                    let _ = queue.try_send(close_message(reason.into()));
                    if writing {
                        let _ = timeout(CLOSE_LIMIT, &mut writer).await;
                        writing = false;
                    }
                }
                break;
            }
            None => break,
        };

        // What arrives after a close is not delivered
        if code.is_some() { continue; }
        if let Some(on_message) = route.on_message {
            state = call(state, move |ptr| {
                let size = data.len();
                let mut data = Vec::from(data);
                data.push(0);
                let message = WsMsg { data: data.as_ptr() as *const c_char, size, binary };
                on_message(ptr, &WsConn { id, room }, &message);
            }).await;
        }
        deadline = Instant::now() + SILENCE;
    }

    PEERS.write().unwrap().remove(&id);
    if writing { writer.abort(); }
    if let Some(on_close) = route.on_close {
        let code = code.unwrap_or(ABNORMAL) as i64;
        call(state, move |ptr| on_close(ptr, &WsConn { id, room }, code)).await;
    }
    // The headers lent to Carla are valid up to here
    drop(peer);
}
