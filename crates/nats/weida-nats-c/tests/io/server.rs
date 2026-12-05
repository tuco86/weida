//! A minimal NATS server on loopback, for the round trips through the C ABI:
//! the Rust integration tests (`tests/io/abi.rs`) and the C smoke
//! (`examples/smoke_server.rs`, started by `smoke.sh`) share it. It is
//! faithful on the wire for the handful of operations those exercise and
//! deliberately nothing more: routing by subject with the two wildcards and
//! queue groups, `no_responders`, headers, `UNSUB` with a count, one
//! authentication check per plan, TLS, and two commands a test sends as a
//! publish (`ldm.now` makes the server announce Lame Duck Mode, `kill.now`
//! drops the connection).
//!
//! It is a scripted peer in the sense of `crates/nats/weida-nats/tests`, not
//! an independent implementation: it proves the ABI drives the library, and
//! interoperability with `nats-server` is the library's own `#[ignore]`d
//! suite.

#![allow(dead_code)]

use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// The nonce every plan offers in its `INFO`, and the signature and public
/// key the `Nkey` plan accepts for it.
pub const NONCE: &str = "nonce-0123_-";
pub const SIGNATURE: &str = "c2lnbmVk";
pub const PUBLIC_KEY: &str = "UPUB";
/// The token the `Token` plan accepts.
pub const TOKEN: &str = "t0k3n";

/// What the server does with the connections it accepts.
#[derive(Clone)]
pub enum Plan {
    /// Accept everyone, route what is published to what is subscribed.
    Serve,
    /// As `Serve`, with this `max_payload` in the `INFO`.
    SmallPayload(u64),
    /// As `Serve`, without `headers` in the `INFO`.
    NoHeaders,
    /// Require `TOKEN`; answer anything else `-ERR 'Authorization Violation'`
    /// and close.
    Token,
    /// Require `PUBLIC_KEY` and `SIGNATURE` for `NONCE`.
    Nkey,
    /// As `Serve`, refusing publishes to `denied.*` and subscriptions to
    /// `denied.>` as the real server does, without closing.
    Permissions,
    /// As `Serve`, over TLS with this configuration.
    Tls(Arc<rustls::ServerConfig>),
}

/// What the server saw, for the assertions.
#[derive(Default)]
pub struct Seen {
    /// Connections accepted.
    pub connects: AtomicUsize,
    /// The `CONNECT` lines, in the order they came.
    pub connect_lines: Mutex<Vec<String>>,
    /// Messages routed.
    pub routed: AtomicUsize,
}

pub struct Server {
    address: SocketAddr,
    pub seen: Arc<Seen>,
}

impl Server {
    /// Binds an ephemeral loopback port and serves it on threads of its own
    /// until the process ends.
    pub fn start(plan: Plan) -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a loopback port");
        let address = listener.local_addr().expect("a bound address");
        let seen = Arc::new(Seen::default());
        let shared = Arc::clone(&seen);
        let registry = Arc::new(Registry::default());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let (seen, plan, registry) =
                    (Arc::clone(&shared), plan.clone(), Arc::clone(&registry));
                std::thread::spawn(move || {
                    let _ = stream.set_nodelay(true);
                    // A client that goes away ends its thread, which is the
                    // only way a connection ends here.
                    let _ = serve(stream, &plan, &seen, &registry);
                });
            }
        });
        Server { address, seen }
    }

    pub fn host(&self) -> String {
        self.address.ip().to_string()
    }

    pub fn port(&self) -> u16 {
        self.address.port()
    }
}

/// One connection's way to write to its client, shared with the threads of
/// the connections that route to it.
type Out = Arc<Mutex<Box<dyn Write + Send>>>;

struct Sub {
    connection: u64,
    sid: String,
    pattern: String,
    queue: Option<String>,
    out: Out,
    /// `UNSUB <sid> <max>`: remove after this many messages.
    remaining: Option<u64>,
}

#[derive(Default)]
struct Registry {
    subs: Mutex<Vec<Sub>>,
    next: AtomicU64,
}

/// A TLS stream both the reader and the writers of a connection share.
struct Shared<S>(Arc<Mutex<S>>);

impl<S: Read> Read for Shared<S> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).read(buf)
    }
}

impl<S: Write> Write for Shared<S> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).flush()
    }
}

fn serve(stream: TcpStream, plan: &Plan, seen: &Seen, registry: &Registry) -> io::Result<()> {
    seen.connects.fetch_add(1, Ordering::SeqCst);
    let id = registry.next.fetch_add(1, Ordering::SeqCst);
    let info = info_line(plan, &stream);
    let mut raw = stream.try_clone()?;
    raw.write_all(info.as_bytes())?;
    if let Plan::Tls(config) = plan {
        // Nothing is read through the TLS session until the client's
        // handshake starts, which is its first read.
        let session =
            rustls::ServerConnection::new(Arc::clone(config)).map_err(io::Error::other)?;
        let tls = Arc::new(Mutex::new(rustls::StreamOwned::new(session, stream)));
        let out: Out = Arc::new(Mutex::new(Box::new(Shared(Arc::clone(&tls)))));
        converse(BufReader::new(Shared(tls)), out, id, plan, seen, registry)
    } else {
        let out: Out = Arc::new(Mutex::new(Box::new(raw)));
        converse(BufReader::new(stream), out, id, plan, seen, registry)
    }
}

fn info_line(plan: &Plan, stream: &TcpStream) -> String {
    let max_payload = match plan {
        Plan::SmallPayload(max) => *max,
        _ => 1_048_576,
    };
    let headers = !matches!(plan, Plan::NoHeaders);
    let auth = matches!(plan, Plan::Token | Plan::Nkey);
    let tls = matches!(plan, Plan::Tls(_));
    let port = stream.local_addr().map_or(0, |a| a.port());
    format!(
        "INFO {{\"server_id\":\"S1\",\"server_name\":\"loopback\",\"version\":\"2.14.0\",\
         \"proto\":1,\"host\":\"127.0.0.1\",\"port\":{port},\"max_payload\":{max_payload},\
         \"headers\":{headers},\"auth_required\":{auth},\"tls_required\":{tls},\
         \"nonce\":\"{NONCE}\",\"connect_urls\":[\"127.0.0.1:{port}\"]}}\r\n"
    )
}

fn write_to(out: &Out, bytes: &[u8]) {
    let mut out = out.lock().unwrap_or_else(|e| e.into_inner());
    // A peer that is gone is found out by its own reader.
    let _ = out.write_all(bytes).and_then(|()| out.flush());
}

/// One text field of a `CONNECT` object, as the client wrote it.
fn field<'a>(connect: &'a str, name: &str) -> Option<&'a str> {
    let key = format!("\"{name}\":\"");
    let start = connect.find(&key)? + key.len();
    let end = connect[start..].find('"')? + start;
    Some(&connect[start..end])
}

fn accepts(plan: &Plan, connect: &str) -> bool {
    match plan {
        Plan::Token => field(connect, "auth_token") == Some(TOKEN),
        Plan::Nkey => {
            field(connect, "nkey") == Some(PUBLIC_KEY) && field(connect, "sig") == Some(SIGNATURE)
        }
        _ => true,
    }
}

fn converse<R: Read>(
    mut reader: BufReader<R>,
    out: Out,
    id: u64,
    plan: &Plan,
    seen: &Seen,
    registry: &Registry,
) -> io::Result<()> {
    let result = loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            break Ok(());
        }
        let line = line.trim_end_matches(['\r', '\n']);
        let (verb, rest) = line.split_once(' ').unwrap_or((line, ""));
        match verb.to_ascii_uppercase().as_str() {
            "CONNECT" => {
                seen.connect_lines
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(rest.to_owned());
                if !accepts(plan, rest) {
                    write_to(&out, b"-ERR 'Authorization Violation'\r\n");
                    break Ok(());
                }
                // The no-responder answer is the connection's to ask for.
                CLAIMS.with(|c| *c.borrow_mut() = rest.contains("\"no_responders\":true"));
            }
            "PING" => write_to(&out, b"PONG\r\n"),
            "PONG" => {}
            "SUB" => {
                let parts: Vec<&str> = rest.split(' ').collect();
                let (subject, queue, sid) = match parts.as_slice() {
                    [subject, sid] => (*subject, None, *sid),
                    [subject, queue, sid] => (*subject, Some((*queue).to_owned()), *sid),
                    _ => break Ok(()),
                };
                if matches!(plan, Plan::Permissions) && subject.starts_with("denied.") {
                    let refusal = format!(
                        "-ERR 'Permissions Violation for Subscription to \"{subject}\" (sid \"{sid}\")'\r\n"
                    );
                    write_to(&out, refusal.as_bytes());
                    continue;
                }
                registry
                    .subs
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(Sub {
                        connection: id,
                        sid: sid.to_owned(),
                        pattern: subject.to_owned(),
                        queue,
                        out: Arc::clone(&out),
                        remaining: None,
                    });
            }
            "UNSUB" => {
                let mut parts = rest.split(' ');
                let sid = parts.next().unwrap_or_default();
                let max = parts.next().and_then(|n| n.parse::<u64>().ok());
                let mut subs = registry.subs.lock().unwrap_or_else(|e| e.into_inner());
                match max {
                    None => subs.retain(|s| !(s.connection == id && s.sid == sid)),
                    Some(max) => {
                        for s in subs
                            .iter_mut()
                            .filter(|s| s.connection == id && s.sid == sid)
                        {
                            s.remaining = Some(max);
                        }
                    }
                }
            }
            verb @ ("PUB" | "HPUB") => {
                let parts: Vec<&str> = rest.split(' ').collect();
                let headed = verb == "HPUB";
                let (subject, reply, header_len, total) = match (headed, parts.as_slice()) {
                    (false, [subject, n]) => (*subject, None, 0, n.parse::<usize>().unwrap_or(0)),
                    (false, [subject, reply, n]) => {
                        (*subject, Some(*reply), 0, n.parse::<usize>().unwrap_or(0))
                    }
                    (true, [subject, h, n]) => (
                        *subject,
                        None,
                        h.parse::<usize>().unwrap_or(0),
                        n.parse::<usize>().unwrap_or(0),
                    ),
                    (true, [subject, reply, h, n]) => (
                        *subject,
                        Some(*reply),
                        h.parse::<usize>().unwrap_or(0),
                        n.parse::<usize>().unwrap_or(0),
                    ),
                    _ => break Ok(()),
                };
                let mut body = vec![0u8; total + 2];
                reader.read_exact(&mut body)?;
                body.truncate(total);
                if matches!(plan, Plan::Permissions) && subject.starts_with("denied.") {
                    let refusal =
                        format!("-ERR 'Permissions Violation for Publish to \"{subject}\"'\r\n");
                    write_to(&out, refusal.as_bytes());
                    continue;
                }
                match subject {
                    "ldm.now" => {
                        let info = "INFO {\"server_id\":\"S1\",\"ldm\":true}\r\n";
                        write_to(&out, info.as_bytes());
                        continue;
                    }
                    "kill.now" => break Ok(()),
                    _ => {}
                }
                let delivered = route(registry, subject, reply, header_len, &body, headed);
                seen.routed.fetch_add(delivered, Ordering::SeqCst);
                if delivered == 0 && reply.is_some() && CLAIMS.with(|c| *c.borrow()) {
                    // No interest: the fast no-responder answer, to the
                    // requester's own inbox subscription.
                    no_responders(registry, id, reply.unwrap_or_default());
                }
            }
            _ => write_to(&out, b"-ERR 'Unknown Protocol Operation'\r\n"),
        }
    };
    registry
        .subs
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .retain(|s| s.connection != id);
    result
}

thread_local! {
    /// Whether this connection's `CONNECT` claimed `no_responders`.
    static CLAIMS: std::cell::RefCell<bool> = const { std::cell::RefCell::new(false) };
}

fn matches(pattern: &str, subject: &str) -> bool {
    let mut subject = subject.split('.');
    let mut pattern = pattern.split('.').peekable();
    while let Some(token) = pattern.next() {
        if token == ">" {
            return pattern.peek().is_none() && subject.next().is_some();
        }
        match subject.next() {
            None => return false,
            Some(_) if token == "*" => {}
            Some(t) if t == token => {}
            Some(_) => return false,
        }
    }
    subject.next().is_none()
}

/// Delivers a publication to every matching plain subscription and to one
/// member of every matching queue group; returns how many copies went out.
fn route(
    registry: &Registry,
    subject: &str,
    reply: Option<&str>,
    header_len: usize,
    body: &[u8],
    headed: bool,
) -> usize {
    let mut subs = registry.subs.lock().unwrap_or_else(|e| e.into_inner());
    let mut groups: HashMap<String, usize> = HashMap::new();
    let mut chosen = Vec::new();
    for (index, sub) in subs.iter().enumerate() {
        if !matches(&sub.pattern, subject) {
            continue;
        }
        match &sub.queue {
            None => chosen.push(index),
            Some(group) => {
                // The first member of each group, which is all a test of
                // "one eligible delivery" needs to see.
                groups.entry(group.clone()).or_insert_with(|| {
                    chosen.push(index);
                    index
                });
            }
        }
    }
    let mut finished = Vec::new();
    for &index in &chosen {
        let sub = &mut subs[index];
        let reply_part = reply.map(|r| format!(" {r}")).unwrap_or_default();
        let mut frame = if headed {
            format!(
                "HMSG {subject} {}{reply_part} {header_len} {}\r\n",
                sub.sid,
                body.len()
            )
            .into_bytes()
        } else {
            format!("MSG {subject} {}{reply_part} {}\r\n", sub.sid, body.len()).into_bytes()
        };
        frame.extend_from_slice(body);
        frame.extend_from_slice(b"\r\n");
        write_to(&sub.out, &frame);
        if let Some(left) = sub.remaining.as_mut() {
            *left = left.saturating_sub(1);
            if *left == 0 {
                finished.push(index);
            }
        }
    }
    let delivered = chosen.len();
    finished.sort_unstable();
    for index in finished.into_iter().rev() {
        subs.remove(index);
    }
    delivered
}

/// The `NATS/1.0 503` the server sends a requester whose request found no
/// interest, on the requester's own inbox subscription.
fn no_responders(registry: &Registry, connection: u64, reply: &str) {
    let subs = registry.subs.lock().unwrap_or_else(|e| e.into_inner());
    let Some(sub) = subs
        .iter()
        .find(|s| s.connection == connection && matches(&s.pattern, reply))
    else {
        return;
    };
    let status = "NATS/1.0 503\r\n\r\n";
    let frame = format!(
        "HMSG {reply} {} {} {}\r\n{status}\r\n",
        sub.sid,
        status.len(),
        status.len()
    );
    write_to(&sub.out, frame.as_bytes());
}
