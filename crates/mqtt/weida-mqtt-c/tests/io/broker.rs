//! A minimal MQTT 5.0 broker on loopback, for the round trips through the C
//! ABI: the Rust integration tests (`tests/io/abi.rs`) and the C smoke
//! (`examples/smoke_broker.rs`, started by `smoke.sh`) share it. It is
//! faithful on the wire for the handful of packets those exercise and
//! deliberately nothing more: a client's subscriptions match what it
//! publishes, so one connection is its own subscriber.
//!
//! It is a scripted peer in the sense of `crates/mqtt/weida-mqtt/tests`, not
//! an independent implementation: it proves the ABI drives the library, and
//! interoperability is measured by the library's own tests against rumqttd
//! and rmqtt.

#![allow(dead_code)]

use std::collections::HashSet;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// What the broker does with the connections it accepts.
#[derive(Clone)]
pub enum Plan {
    /// Accept, answer every request, and deliver a client's publish back to
    /// the client's own matching subscriptions.
    Serve,
    /// Answer every CONNECT with this CONNACK reason code and close.
    Refuse(u8),
    /// As `Serve`, except that the **first** connection reads one QoS 1
    /// PUBLISH and closes without acknowledging it: the lost PUBACK a
    /// session exists to survive.
    LoseFirstAck,
    /// As `Serve`, over TLS with this configuration (`mqtts`).
    Tls(Arc<rustls::ServerConfig>),
}

/// What the broker saw, for the assertions.
#[derive(Default)]
pub struct Seen {
    /// Connections accepted.
    pub connects: AtomicUsize,
    /// PUBLISH packets read.
    pub publishes: AtomicUsize,
    /// Whether any PUBLISH arrived with DUP 1.
    pub dup: AtomicBool,
    /// The `Authentication Data` of the client's last AUTH.
    pub auth_data: Mutex<Option<Vec<u8>>>,
    sessions: Mutex<HashSet<String>>,
}

pub struct Broker {
    address: SocketAddr,
    pub seen: Arc<Seen>,
}

impl Broker {
    /// Binds an ephemeral loopback port and serves it on threads of its own
    /// until the process ends.
    pub fn start(plan: Plan) -> Broker {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a loopback port");
        let address = listener.local_addr().expect("a bound address");
        let seen = Arc::new(Seen::default());
        let shared = Arc::clone(&seen);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let seen = Arc::clone(&shared);
                let plan = plan.clone();
                std::thread::spawn(move || {
                    // A client that goes away ends its thread, which is the
                    // only way a connection ends here.
                    let _ = stream.set_nodelay(true);
                    let _ = match &plan {
                        Plan::Tls(config) => {
                            let session = rustls::ServerConnection::new(Arc::clone(config))
                                .expect("a server session");
                            serve(rustls::StreamOwned::new(session, stream), &plan, &seen)
                        }
                        _ => serve(stream, &plan, &seen),
                    };
                });
            }
        });
        Broker { address, seen }
    }

    /// `host:port`, as a connect takes it.
    pub fn address(&self) -> String {
        self.address.to_string()
    }

    pub fn port(&self) -> u16 {
        self.address.port()
    }
}

/// One packet: its type, its fixed-header flags and its body.
struct Packet {
    kind: u8,
    flags: u8,
    body: Vec<u8>,
}

fn read_packet(stream: &mut impl Read) -> io::Result<Packet> {
    let mut first = [0u8; 1];
    stream.read_exact(&mut first)?;
    let mut len = 0usize;
    let mut shift = 0;
    loop {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte)?;
        len |= usize::from(byte[0] & 0x7F) << shift;
        if byte[0] & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    Ok(Packet {
        kind: first[0] >> 4,
        flags: first[0] & 0x0F,
        body,
    })
}

fn varint(mut value: usize, out: &mut Vec<u8>) {
    loop {
        let byte = (value & 0x7F) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    varint(body.len(), &mut out);
    out.extend_from_slice(body);
    out
}

fn string(text: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(text.len() as u16).to_be_bytes());
    out.extend_from_slice(text.as_bytes());
}

/// A cursor over a packet body.
struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> &'a [u8] {
        let taken = &self.bytes[self.at..self.at + n];
        self.at += n;
        taken
    }

    fn u8(&mut self) -> u8 {
        self.take(1)[0]
    }

    fn u16(&mut self) -> u16 {
        u16::from_be_bytes(self.take(2).try_into().expect("two bytes"))
    }

    fn varint(&mut self) -> usize {
        let mut value = 0usize;
        let mut shift = 0;
        loop {
            let byte = self.u8();
            value |= usize::from(byte & 0x7F) << shift;
            if byte & 0x80 == 0 {
                return value;
            }
            shift += 7;
        }
    }

    fn string(&mut self) -> &'a str {
        let len = usize::from(self.u16());
        std::str::from_utf8(self.take(len)).expect("UTF-8")
    }

    fn rest(&self) -> &'a [u8] {
        &self.bytes[self.at..]
    }

    fn done(&self) -> bool {
        self.at >= self.bytes.len()
    }
}

/// The value of property `id` in a property block, as its raw bytes (a
/// string or binary value without its length prefix).
fn property(block: &[u8], id: u8) -> Option<Vec<u8>> {
    let mut r = Reader {
        bytes: block,
        at: 0,
    };
    while !r.done() {
        let this = r.u8();
        let value = match this {
            // Byte.
            0x01 | 0x17 | 0x19 | 0x24 | 0x25 | 0x28 | 0x29 | 0x2A => r.take(1).to_vec(),
            // Two Byte Integer.
            0x13 | 0x21 | 0x22 | 0x23 => r.take(2).to_vec(),
            // Four Byte Integer.
            0x02 | 0x11 | 0x18 | 0x27 => r.take(4).to_vec(),
            // Variable Byte Integer.
            0x0B => r.varint().to_be_bytes().to_vec(),
            // UTF-8 String and Binary Data.
            0x03 | 0x08 | 0x12 | 0x15 | 0x1A | 0x1C | 0x1F | 0x09 | 0x16 => {
                let len = usize::from(r.u16());
                r.take(len).to_vec()
            }
            // String Pair.
            0x26 => {
                let key = usize::from(r.u16());
                r.take(key);
                let value = usize::from(r.u16());
                r.take(value).to_vec()
            }
            other => panic!("the broker does not know property {other:#x}"),
        };
        if this == id {
            return Some(value);
        }
    }
    None
}

struct Connect {
    client_id: String,
    clean_start: bool,
    auth_method: Option<String>,
}

fn parse_connect(body: &[u8]) -> Connect {
    let mut r = Reader { bytes: body, at: 0 };
    r.take(2 + 4 + 1);
    let flags = r.u8();
    r.take(2);
    let props = r.varint();
    let auth_method =
        property(r.take(props), 0x15).map(|method| String::from_utf8(method).expect("UTF-8"));
    Connect {
        client_id: r.string().to_owned(),
        clean_start: flags & 0b10 != 0,
        auth_method,
    }
}

fn connack(reason: u8, session_present: bool, properties: &[u8]) -> Vec<u8> {
    let mut body = vec![u8::from(session_present), reason];
    varint(properties.len(), &mut body);
    body.extend_from_slice(properties);
    packet(0x20, &body)
}

fn serve<S: Read + Write>(mut stream: S, plan: &Plan, seen: &Seen) -> io::Result<()> {
    let hello = read_packet(&mut stream)?;
    assert_eq!(hello.kind, 1, "the first packet is a CONNECT");
    let connect = parse_connect(&hello.body);
    let nth = seen.connects.fetch_add(1, Ordering::SeqCst);

    if let Plan::Refuse(code) = *plan {
        return stream.write_all(&connack(code, false, &[]));
    }
    let present = !connect.clean_start
        && seen
            .sessions
            .lock()
            .expect("unpoisoned")
            .contains(&connect.client_id);
    seen.sessions
        .lock()
        .expect("unpoisoned")
        .insert(connect.client_id.clone());

    match connect.auth_method {
        // Enhanced authentication: one challenge, the client's answer, then
        // the CONNACK that carries the server's proof.
        Some(method) => {
            let mut props = vec![0x15];
            string(&method, &mut props);
            props.push(0x16);
            props.extend_from_slice(&(b"challenge-1".len() as u16).to_be_bytes());
            props.extend_from_slice(b"challenge-1");
            let mut body = vec![0x18];
            varint(props.len(), &mut body);
            body.extend_from_slice(&props);
            stream.write_all(&packet(0xF0, &body))?;

            let answer = read_packet(&mut stream)?;
            assert_eq!(answer.kind, 15, "the answer is an AUTH");
            let mut r = Reader {
                bytes: &answer.body,
                at: 0,
            };
            r.u8();
            let block = r.varint();
            *seen.auth_data.lock().expect("unpoisoned") = property(r.take(block), 0x16);

            let mut props = vec![0x15];
            string(&method, &mut props);
            props.push(0x16);
            props.extend_from_slice(&(b"proof-1".len() as u16).to_be_bytes());
            props.extend_from_slice(b"proof-1");
            stream.write_all(&connack(0, present, &props))?;
        }
        None => stream.write_all(&connack(0, present, &[]))?,
    }

    let mut filters: Vec<(String, u8)> = Vec::new();
    let mut next_id = 1u16;
    loop {
        let incoming = read_packet(&mut stream)?;
        let mut r = Reader {
            bytes: &incoming.body,
            at: 0,
        };
        match incoming.kind {
            // PUBLISH.
            3 => {
                seen.publishes.fetch_add(1, Ordering::SeqCst);
                if incoming.flags & 0b1000 != 0 {
                    seen.dup.store(true, Ordering::SeqCst);
                }
                let qos = (incoming.flags >> 1) & 0b11;
                let topic = r.string().to_owned();
                let id = (qos > 0).then(|| r.u16());
                let block = r.varint();
                r.take(block);
                let payload = r.rest();
                if matches!(plan, Plan::LoseFirstAck) && nth == 0 && qos == 1 {
                    return Ok(());
                }
                if let Some(id) = id {
                    stream.write_all(&packet(0x40, &id.to_be_bytes()))?;
                }
                let granted = filters
                    .iter()
                    .filter(|(filter, _)| weida_mqtt_rs::matches(filter, &topic))
                    .map(|(_, qos)| *qos)
                    .max();
                if let Some(max) = granted {
                    let out_qos = qos.min(max);
                    let mut body = Vec::new();
                    string(&topic, &mut body);
                    if out_qos > 0 {
                        body.extend_from_slice(&next_id.to_be_bytes());
                        next_id += 1;
                    }
                    body.push(0);
                    body.extend_from_slice(payload);
                    stream.write_all(&packet(0x30 | (out_qos << 1), &body))?;
                }
            }
            // SUBSCRIBE.
            8 => {
                let id = r.u16();
                let block = r.varint();
                r.take(block);
                let mut codes = Vec::new();
                while !r.done() {
                    let filter = r.string().to_owned();
                    let qos = r.u8() & 0b11;
                    filters.retain(|(existing, _)| *existing != filter);
                    filters.push((filter, qos));
                    codes.push(qos);
                }
                let mut body = id.to_be_bytes().to_vec();
                body.push(0);
                body.extend_from_slice(&codes);
                stream.write_all(&packet(0x90, &body))?;
            }
            // UNSUBSCRIBE.
            10 => {
                let id = r.u16();
                let block = r.varint();
                r.take(block);
                let mut codes = Vec::new();
                while !r.done() {
                    let filter = r.string().to_owned();
                    let before = filters.len();
                    filters.retain(|(existing, _)| *existing != filter);
                    // 0x00 deleted, 0x11 no subscription existed.
                    codes.push(if filters.len() < before { 0x00 } else { 0x11 });
                }
                let mut body = id.to_be_bytes().to_vec();
                body.push(0);
                body.extend_from_slice(&codes);
                stream.write_all(&packet(0xB0, &body))?;
            }
            // PINGREQ.
            12 => stream.write_all(&[0xD0, 0x00])?,
            // DISCONNECT.
            14 => return Ok(()),
            // PUBACK, PUBREC, PUBREL, PUBCOMP and AUTH after the handshake
            // need no answer here.
            _ => {}
        }
    }
}
