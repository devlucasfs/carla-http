//! A closed-loop load generator that does as little as possible for each request, so that it
//! isn't what is measured: `load <h1|h2|h3> <port> <path> <expected body> <connections>
//! <requests in flight on each> <seconds>`. In HTTP/1.1 more than one in flight is pipelining.
//! It prints one line: requests/s, errors, and p50, p99 and p99.9 in microseconds.

use std::{collections::VecDeque, sync::{Arc, atomic::{AtomicBool, Ordering}}, time::{Duration, Instant}};

use bytes::{Buf, Bytes, BytesMut};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpStream};

struct Stats { done: u64, errors: u64, times: Vec<u32> }

impl Stats {
    fn new() -> Self { Self { done: 0, errors: 0, times: vec![0; 200_000] } }
    fn add(&mut self, start: Instant) {
        self.done += 1;
        let slot = (start.elapsed().as_micros() as usize / 5).min(self.times.len() - 1);
        self.times[slot] += 1;
    }
}

struct Plan { port: u16, path: String, body: String, flight: usize, on: AtomicBool, stop: AtomicBool }

impl Plan {
    fn stopped(&self) -> bool { self.stop.load(Ordering::Relaxed) }
}

#[derive(Debug)]
struct Anyone(Arc<rustls::crypto::CryptoProvider>);
impl rustls::client::danger::ServerCertVerifier for Anyone {
    fn verify_server_cert(&self, _: &rustls::pki_types::CertificateDer, _: &[rustls::pki_types::CertificateDer],
        _: &rustls::pki_types::ServerName, _: &[u8], _: rustls::pki_types::UnixTime)
        -> Result<rustls::client::danger::ServerCertVerified, rustls::Error>
    { Ok(rustls::client::danger::ServerCertVerified::assertion()) }
    fn verify_tls12_signature(&self, _: &[u8], _: &rustls::pki_types::CertificateDer, _: &rustls::DigitallySignedStruct)
        -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
    { Ok(rustls::client::danger::HandshakeSignatureValid::assertion()) }
    fn verify_tls13_signature(&self, _: &[u8], _: &rustls::pki_types::CertificateDer, _: &rustls::DigitallySignedStruct)
        -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
    { Ok(rustls::client::danger::HandshakeSignatureValid::assertion()) }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

fn tls(alpn: &[u8]) -> rustls::ClientConfig {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13]).unwrap()
        .dangerous().with_custom_certificate_verifier(Arc::new(Anyone(provider)))
        .with_no_client_auth();
    config.alpn_protocols = vec![alpn.to_vec()];
    config
}

async fn connect(port: u16) -> TcpStream {
    let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    stream.set_nodelay(true).unwrap();
    stream
}

async fn h1(plan: Arc<Plan>) -> Stats {
    let mut stats = Stats::new();
    let mut stream = connect(plan.port).await;
    let one = format!("GET {} HTTP/1.1\r\nHost: localhost:{}\r\nUser-Agent: load\r\nAccept: */*\r\n\r\n", plan.path, plan.port);
    let all = one.repeat(plan.flight);
    let mut buffer = BytesMut::with_capacity(64 * 1024);
    let mut size = 0;
    while !plan.stopped() {
        let start = Instant::now();
        stream.write_all(all.as_bytes()).await.unwrap();
        let mut left = plan.flight;
        while left > 0 {
            if size == 0 || buffer.len() < size {
                if stream.read_buf(&mut buffer).await.unwrap() == 0 { stats.errors += left as u64; return stats; }
            }
            // The first tells the size of the others: only the date changes
            if size == 0 {
                let Some(head) = buffer.windows(4).position(|w| w == b"\r\n\r\n") else { continue };
                let text = String::from_utf8_lossy(&buffer[..head]).to_lowercase();
                let body: usize = text.split("content-length: ").nth(1).expect("no length")
                    .split("\r\n").next().unwrap().parse().unwrap();
                size = head + 4 + body;
            }
            while left > 0 && buffer.len() >= size {
                let good = buffer.starts_with(b"HTTP/1.1 200") && buffer[..size].ends_with(plan.body.as_bytes());
                if !good { stats.errors += 1; }
                if plan.on.load(Ordering::Relaxed) { stats.add(start); }
                buffer.advance(size);
                left -= 1;
            }
        }
    }
    stats
}

/* HTTP/2 by hand: every request is the same bytes with another stream id */
async fn h2(plan: Arc<Plan>) -> Stats {
    let mut stats = Stats::new();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(tls(b"h2")));
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let mut stream = connector.connect(name, connect(plan.port).await).await.unwrap();

    // :method GET, :scheme https, and :path and :authority as literals that aren't indexed
    let mut block = vec![0x82, 0x87, 0x04, plan.path.len() as u8];
    block.extend(plan.path.as_bytes());
    block.extend([0x01, 9]);
    block.extend(b"localhost");
    let frame = |out: &mut Vec<u8>, kind: u8, flags: u8, id: u32, body: &[u8]| {
        out.extend(&(body.len() as u32).to_be_bytes()[1..]);
        out.extend([kind, flags]);
        out.extend(id.to_be_bytes());
        out.extend(body);
    };

    let mut out = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    // no push, no dynamic table, and big windows
    frame(&mut out, 4, 0, 0, &[0, 1, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 4, 0x3f, 0xff, 0xff, 0xff]);
    frame(&mut out, 8, 0, 0, &0x3fff_0000u32.to_be_bytes());

    let mut id = 1u32;
    let mut started = VecDeque::new();   // (id, start), by id
    let mut buffer = BytesMut::with_capacity(256 * 1024);
    let (mut received, mut open) = (0u32, 0);
    loop {
        if !plan.stopped() {
            let now = Instant::now();
            while open < plan.flight {
                frame(&mut out, 1, 5, id, &block);
                started.push_back((id, Some(now)));
                id += 2;
                open += 1;
            }
        } else if open == 0 { return stats; }
        if received > 1 << 28 { frame(&mut out, 8, 0, 0, &received.to_be_bytes()); received = 0; }
        stream.write_all(&out).await.unwrap();
        stream.flush().await.unwrap();
        out.clear();

        if stream.read_buf(&mut buffer).await.unwrap_or(0) == 0 { stats.errors += open as u64; return stats; }
        while buffer.len() >= 9 {
            let size = u32::from_be_bytes([0, buffer[0], buffer[1], buffer[2]]) as usize;
            if buffer.len() < 9 + size { break; }
            let (kind, flags) = (buffer[3], buffer[4]);
            let stream_id = u32::from_be_bytes(buffer[5..9].try_into().unwrap());
            let body = &buffer[9..9 + size];
            match kind {
                0 => {
                    received += size as u32;
                    if size > 0 && body != plan.body.as_bytes() { stats.errors += 1; }
                }
                1 => {
                    // an update of the size of the table may come before `:status 200`
                    let status = if body[0] & 0xe0 == 0x20 { body[1] } else { body[0] };
                    if status != 0x88 { stats.errors += 1; }
                }
                4 if flags & 1 == 0 => frame(&mut out, 4, 1, 0, &[]),
                6 if flags & 1 == 0 => { let body = body.to_vec(); frame(&mut out, 6, 1, 0, &body); }
                7 => { eprintln!("GOAWAY {body:?}"); stats.errors += open as u64; return stats; }
                _ => {}
            }
            if kind == 3 || (kind <= 1 && flags & 1 == 1) {
                if kind == 3 { stats.errors += 1; }
                open -= 1;
                let first = started[0].0;
                let slot = ((stream_id - first) / 2) as usize;
                if let Some(start) = started[slot].1.take() && plan.on.load(Ordering::Relaxed) && kind != 3 { stats.add(start); }
                while started.front().is_some_and(|(_, start)| start.is_none()) { started.pop_front(); }
            }
            buffer.advance(9 + size);
        }
    }
}

async fn h3(plan: Arc<Plan>) -> Stats {
    let config = quinn::crypto::rustls::QuicClientConfig::try_from(tls(b"h3")).unwrap();
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(config)));
    let quic = endpoint.connect(([127, 0, 0, 1], plan.port).into(), "localhost").unwrap().await.unwrap();
    let (mut connection, send) = h3::client::builder().send_grease(false)
        .build::<_, _, Bytes>(h3_quinn::Connection::new(quic)).await.unwrap();
    tokio::spawn(async move { connection.wait_idle().await });

    let tasks: Vec<_> = (0..plan.flight).map(|_| {
        let (plan, mut send) = (plan.clone(), send.clone());
        tokio::spawn(async move {
            let mut stats = Stats::new();
            let uri: http::Uri = format!("https://localhost{}", plan.path).parse().unwrap();
            while !plan.stopped() {
                let start = Instant::now();
                let good = async {
                    let mut stream = send.send_request(http::Request::get(uri.clone()).body(()).unwrap()).await.ok()?;
                    stream.finish().await.ok()?;
                    let status = stream.recv_response().await.ok()?.status();
                    let mut body = Vec::<u8>::new();
                    while let Some(mut piece) = stream.recv_data().await.ok()? {
                        while piece.has_remaining() { let n = piece.chunk().len(); body.extend(piece.chunk()); piece.advance(n); }
                    }
                    (status == 200 && body == plan.body.as_bytes()).then_some(())
                }.await.is_some();
                if !good { eprintln!("a bad answer, after {:?}", start.elapsed()); stats.errors += 1; if stats.errors > 100 { break; } }
                else if plan.on.load(Ordering::Relaxed) { stats.add(start); }
            }
            stats
        })
    }).collect();
    let mut all = Stats::new();
    for task in tasks { merge(&mut all, task.await.unwrap()); }
    all
}

fn merge(all: &mut Stats, other: Stats) {
    all.done += other.done;
    all.errors += other.errors;
    for (a, b) in all.times.iter_mut().zip(other.times) { *a += b; }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let plan = Arc::new(Plan {
        port: args[2].parse().unwrap(), path: args[3].clone(), body: args[4].clone(),
        flight: args[6].parse().unwrap(), on: false.into(), stop: false.into(),
    });
    let tasks: Vec<_> = (0..args[5].parse().unwrap()).map(|_| {
        let plan = plan.clone();
        match args[1].as_str() { "h1" => tokio::spawn(h1(plan)), "h2" => tokio::spawn(h2(plan)), _ => tokio::spawn(h3(plan)) }
    }).collect();

    tokio::time::sleep(Duration::from_millis(800)).await; // connecting and warming up
    // run.py measures the CPU of the server between these two lines
    println!("start");
    plan.on.store(true, Ordering::Relaxed);
    let start = Instant::now();
    tokio::time::sleep(Duration::from_secs_f64(args[7].parse().unwrap())).await;
    plan.on.store(false, Ordering::Relaxed);
    let seconds = start.elapsed().as_secs_f64();
    println!("end");
    plan.stop.store(true, Ordering::Relaxed);

    let mut all = Stats::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    for task in tasks {
        // a connection that never answered is an error, with all that was waiting on it
        match tokio::time::timeout_at(deadline, task).await {
            Ok(Ok(stats)) => merge(&mut all, stats),
            Ok(Err(error)) => { eprintln!("a connection failed: {error}"); all.errors += 1; }
            Err(_) => { eprintln!("a connection never ended"); all.errors += 1; }
        }
    }
    let at = |part: f64| {
        let mut left = (all.done as f64 * part) as u64;
        all.times.iter().position(|n| { let found = left < *n as u64; left = left.saturating_sub(*n as u64); found })
            .unwrap_or(0) * 5
    };
    let line = format!("{:.0} {} {} {} {}", all.done as f64 / seconds, all.errors, at(0.5), at(0.99), at(0.999));
    println!("{line}");
    std::process::exit(0); // without waiting for the ones that hang
}
