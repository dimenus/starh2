// axum arm of the SSE/mixed benchmark.
//
// Same contract as tools/sse_bench/hyper/src/main.rs and server.go: GET / is
// the 13-byte oneshot body, GET /sse is a long-lived event stream of
// `data: <unix-nanos>\n\n` from a per-stream ticker (sleep to a deadline, not
// for a duration), GET /sse-broadcast is the same stream fed by ONE ticker for
// every stream, and GET /sse-fed takes its events from UDP datagrams sent by
// tools/sse_bench/feed.go (u64 slot, i64 unix nanos, little-endian). TLS +
// HTTP/2 ALPN, same testdata cert as the other arms.
//
// Why this arm exists beside hyper: axum is a router on hyper and adds no
// HTTP/2 work, so the hyper arm measures the frame engine. This arm measures
// the server an axum user actually writes: a Router, `Sse` over a `Stream`,
// and axum-server for TLS (the crate axum's TLS example points to; it serves
// with hyper-util's auto builder). The difference between the two Rust arms
// is the cost of that idiom: the router, the `Sse` event encoding, the
// Stream adapters and axum-server's accept path.
//
// Runtime is tokio multi-thread; TOKIO_WORKER_THREADS=N pins its width, the
// same lever as GOMAXPROCS.
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::response::sse::{Event, Sse};
use axum::routing::get;
use axum::Router;
use axum_server::accept::NoDelayAcceptor;
use axum_server::tls_rustls::{RustlsAcceptor, RustlsConfig};
use futures_util::stream::{Stream, StreamExt};
use tokio::net::UdpSocket;
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;
use tokio_stream::wrappers::{IntervalStream, WatchStream};

struct Args {
    port: u16,
    interval_ms: u64,
    fed_port: u16,
    fed_slots: usize,
    cert: String,
    key: String,
}

fn parse_args() -> Args {
    let mut args = Args {
        port: 8445,
        interval_ms: 100,
        fed_port: 0,
        fed_slots: 200,
        cert: "testdata/cert.pem".to_string(),
        key: "testdata/key.pem".to_string(),
    };
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < argv.len() {
        let flag = argv[i].trim_start_matches('-');
        let value = argv
            .get(i + 1)
            .unwrap_or_else(|| panic!("missing value for -{flag}"));
        match flag {
            "port" => args.port = value.parse().expect("port"),
            "sse-interval-ms" => args.interval_ms = value.parse().expect("sse-interval-ms"),
            "fed-port" => args.fed_port = value.parse().expect("fed-port"),
            "fed-slots" => args.fed_slots = value.parse().expect("fed-slots"),
            "cert" => args.cert = value.clone(),
            "key" => args.key = value.clone(),
            _ => panic!("unknown flag {}", argv[i]),
        }
        i += 2;
    }
    args
}

fn unix_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock before epoch")
        .as_nanos()
}

struct App {
    interval: Duration,
    ticks: watch::Receiver<u128>,
    fed: Vec<watch::Sender<u128>>,
    fed_next: AtomicU64,
}

type Events = Sse<std::pin::Pin<Box<dyn Stream<Item = Result<Event, Infallible>> + Send>>>;

fn events(stream: impl Stream<Item = u128> + Send + 'static) -> Events {
    Sse::new(
        stream
            .map(|ts| Ok(Event::default().data(ts.to_string())))
            .boxed(),
    )
}

async fn hello() -> &'static str {
    "Hello, World!"
}

async fn sse(State(app): State<Arc<App>>) -> Events {
    // Interval's first tick is immediate; the Go arm waits one period before
    // its first event, so the first tick is one period out. Skip drops ticks
    // for a slow receiver, as Go's Ticker and Kestrel's PeriodicTimer do.
    let mut ticker =
        tokio::time::interval_at(tokio::time::Instant::now() + app.interval, app.interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    events(IntervalStream::new(ticker).map(|_| unix_nanos()))
}

// One ticker task stamps a watch channel; every broadcast stream waits on it,
// so one timer serves all streams. `from_changes` waits for the next tick
// rather than sending the one already stamped, and a stream that misses a
// tick sends the latest stamp once, the rule the other broadcast arms follow.
async fn sse_broadcast(State(app): State<Arc<App>>) -> Events {
    events(WatchStream::from_changes(app.ticks.clone()))
}

// Streams take fed slots in arrival order. A stamp from an earlier stream on
// the slot is not this stream's, so only changes from now on count.
async fn sse_fed(State(app): State<Arc<App>>) -> Events {
    let slot = app.fed_next.fetch_add(1, Ordering::Relaxed) as usize % app.fed.len();
    events(WatchStream::from_changes(app.fed[slot].subscribe()))
}

#[tokio::main]
async fn main() {
    let args = parse_args();
    // ring is the only rustls provider compiled in (Cargo.toml), so rustls
    // picks it as the process default, as in the hyper arm.
    let interval = Duration::from_millis(args.interval_ms);
    let (tick_tx, tick_rx) = watch::channel(0u128);
    let app = Arc::new(App {
        interval,
        ticks: tick_rx,
        fed: (0..args.fed_slots).map(|_| watch::channel(0u128).0).collect(),
        fed_next: AtomicU64::new(0),
    });
    if args.fed_port != 0 {
        let app = app.clone();
        let sock = UdpSocket::bind(("127.0.0.1", args.fed_port))
            .await
            .unwrap_or_else(|e| panic!("bind udp {}: {e}", args.fed_port));
        tokio::spawn(async move {
            let mut dgram = [0u8; 16];
            loop {
                let n = sock.recv(&mut dgram).await.expect("udp recv");
                if n != dgram.len() {
                    continue;
                }
                let slot = u64::from_le_bytes(dgram[0..8].try_into().unwrap()) as usize % app.fed.len();
                let ts = i64::from_le_bytes(dgram[8..16].try_into().unwrap()) as u128;
                app.fed[slot].send_replace(ts);
            }
        });
    }
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            tick_tx.send_replace(unix_nanos());
        }
    });

    let router = Router::new()
        .route("/sse", get(sse))
        .route("/sse-broadcast", get(sse_broadcast))
        .route("/sse-fed", get(sse_fed))
        .fallback(get(hello))
        .with_state(app);

    // RustlsConfig::from_pem_file offers h2 and http/1.1. The other arms
    // offer h2 only, so a client that fails ALPN fails here too instead of
    // silently measuring HTTP/1.1.
    let pem = RustlsConfig::from_pem_file(&args.cert, &args.key)
        .await
        .unwrap_or_else(|e| panic!("load {} / {}: {e}", args.cert, args.key));
    let mut tls = (*pem.get_inner()).clone();
    tls.alpn_protocols = vec![b"h2".to_vec()];
    let tls = RustlsConfig::from_config(Arc::new(tls));

    let addr: SocketAddr = ([127, 0, 0, 1], args.port).into();
    // tokio does not set TCP_NODELAY on accepted sockets, and without it the
    // Linux delayed-ACK timer puts a 40 ms ceiling on small SSE writes (the
    // hyper arm hit it). axum-server's NoDelayAcceptor sets it under TLS.
    let mut server = axum_server::bind(addr)
        .acceptor(RustlsAcceptor::new(tls).acceptor(NoDelayAcceptor::new()));
    // hyper's default is 200, the cap Kestrel raises from 100: run.sh opens
    // 200 streams and then probes on the same socket.
    server.http_builder().http2().max_concurrent_streams(1024);
    let handle = axum_server::Handle::new();
    let server = server.handle(handle.clone());
    let width = tokio::runtime::Handle::current().metrics().num_workers();
    let port = args.port;
    tokio::spawn(async move {
        // Ready only once the socket is bound, so the harness never probes a
        // port nobody listens on.
        if handle.listening().await.is_some() {
            println!("{{\"ready\":true,\"port\":{port},\"width\":{width}}}");
        }
    });
    server
        .serve(router.into_make_service())
        .await
        .unwrap_or_else(|e| panic!("serve {addr}: {e}"));
}
