//! The loopback peer of the integration tests and of the C smoke: a foreign
//! AMQP 1.0 implementation, `fe2o3-amqp`'s acceptor, as `weida-amqp`'s own
//! interop tests use it. It cannot reuse the Rust library's own scripted
//! server: that one is another crate's test code, and the Rust lib's name
//! (`weida_amqp`) is also this crate's.
//!
//! One peer serves one connection with one session and a number of links,
//! each by its role: a link the client attaches as sender is read, and every
//! delivery is answered as the plan says; a link the client attaches as
//! receiver is sent the plan's messages, whose outcomes are recorded. The
//! peer runs on a thread of its own with its own runtime, so the test thread
//! is free to block in the C exports.

#![allow(
    dead_code,
    reason = "the smoke example uses a subset of what the tests do"
)]

use std::net::TcpListener as StdListener;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use fe2o3_amqp::acceptor::{
    ConnectionAcceptor, LinkAcceptor, LinkEndpoint, SessionAcceptor, SupportedReceiverSettleModes,
};
use fe2o3_amqp::types::definitions::{AmqpError, Error as AmqpFailure};
use fe2o3_amqp::types::messaging::{Body, Modified};
use fe2o3_amqp::types::primitives::Value;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

/// What the peer does with a delivery it received.
#[derive(Clone, Debug)]
pub enum Answer {
    Accept,
    /// `rejected` with the `amqp:not-allowed` condition and this description.
    Reject(&'static str),
    Release,
    /// `modified` with these two flags.
    Modify {
        delivery_failed: bool,
        undeliverable_here: bool,
    },
    /// No disposition at all: the delivery stays unsettled at both ends.
    Hold,
}

/// What the peer does.
#[derive(Clone, Debug)]
pub struct Plan {
    /// How many links the peer serves before it waits for the end.
    pub links: usize,
    /// The answer to every delivery of a link the client sends on.
    pub answer: Answer,
    /// The messages (each an `amqp-value` string) the peer sends on a link the
    /// client reads from, one after the other.
    pub to_send: Vec<String>,
    /// Whether the peer honours `rcv-settle-mode=second`.
    pub second: bool,
    /// Whether a link the client reads from stays open once its messages are
    /// sent (it is detached when the plan is over otherwise).
    pub keep_open: bool,
}

impl Plan {
    pub fn serve() -> Plan {
        Plan {
            links: 1,
            answer: Answer::Accept,
            to_send: Vec::new(),
            second: true,
            keep_open: false,
        }
    }
}

/// One delivery the peer read.
#[derive(Clone, Debug)]
pub struct Received {
    /// The body as the peer decoded it (`{:?}` of its `Body<Value>`).
    pub body: String,
    /// `properties.subject`.
    pub subject: Option<String>,
    /// `properties.to`.
    pub to: Option<String>,
    /// `properties.message-id`, `{:?}`.
    pub message_id: Option<String>,
    /// `header.durable`.
    pub durable: Option<bool>,
    /// `application-properties`, `{:?}`.
    pub application_properties: Option<String>,
    /// The peer's whole view of the message, `{:?}`.
    pub whole: String,
}

/// What the peer saw, readable from the test thread.
#[derive(Default)]
pub struct Record {
    pub received: Mutex<Vec<Received>>,
    /// The outcome of each message the peer sent, `{:?}`.
    pub outcomes: Mutex<Vec<String>>,
    /// The names of the links the client attached, with their role: `"sender"`
    /// or `"receiver"` as the client is.
    pub links: Mutex<Vec<(String, &'static str)>>,
}

/// The peer: a thread that serves the plan, and the port it listens on.
pub struct Peer {
    port: u16,
    pub record: Arc<Record>,
    end: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Peer {
    pub fn start(plan: Plan) -> Peer {
        Peer::start_with(plan, None)
    }

    /// As `start`, and the connection is a TLS one: the peer takes the
    /// handshake first (`TlsMode::Direct`).
    pub fn start_tls(plan: Plan, config: Arc<tokio_rustls::rustls::ServerConfig>) -> Peer {
        Peer::start_with(plan, Some(tokio_rustls::TlsAcceptor::from(config)))
    }

    fn start_with(plan: Plan, tls: Option<tokio_rustls::TlsAcceptor>) -> Peer {
        let listener = StdListener::bind("127.0.0.1:0").expect("bind loopback");
        listener.set_nonblocking(true).expect("non-blocking");
        let port = listener.local_addr().expect("local address").port();
        let record = Arc::new(Record::default());
        let (end, ended) = oneshot::channel();
        let thread = {
            let record = Arc::clone(&record);
            std::thread::Builder::new()
                .name("amqp-peer".into())
                .spawn(move || {
                    tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(2)
                        .enable_all()
                        .build()
                        .expect("the peer's runtime")
                        .block_on(serve(listener, plan, record, tls, ended));
                })
                .expect("the peer's thread")
        };
        Peer {
            port,
            record,
            end: Some(end),
            thread: Some(thread),
        }
    }

    pub fn port(&self) -> u16 {
        self.port
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        if let Some(end) = self.end.take() {
            let _ = end.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

async fn serve(
    listener: StdListener,
    plan: Plan,
    record: Arc<Record>,
    tls: Option<tokio_rustls::TlsAcceptor>,
    ended: oneshot::Receiver<()>,
) {
    let listener = TcpListener::from_std(listener).expect("a tokio listener");
    let (stream, _) = listener.accept().await.expect("accept");
    let acceptor = ConnectionAcceptor::new("weida-amqp-c-peer");
    let mut connection = match tls {
        Some(tls) => {
            let stream = tls.accept(stream).await.expect("the TLS handshake");
            acceptor.accept(stream).await.expect("the AMQP handshake")
        }
        None => acceptor.accept(stream).await.expect("the AMQP handshake"),
    };
    let mut session = SessionAcceptor::new()
        .accept(&mut connection)
        .await
        .expect("the answering begin");
    let mut acceptor = LinkAcceptor::new();
    if plan.second {
        acceptor = LinkAcceptor::builder()
            .supported_receiver_settle_modes(SupportedReceiverSettleModes::Both)
            .build();
    }
    let mut tasks = Vec::new();
    for _ in 0..plan.links {
        let endpoint = acceptor
            .accept(&mut session)
            .await
            .expect("the answering attach");
        let (plan, record) = (plan.clone(), Arc::clone(&record));
        tasks.push(tokio::spawn(async move {
            serve_link(endpoint, plan, record).await
        }));
    }
    // The client ends the connection; or the test is over.
    let _ = ended.await;
    for task in tasks {
        task.abort();
    }
    let _ = session.end().await;
    let _ = connection.close().await;
}

async fn serve_link(endpoint: LinkEndpoint, plan: Plan, record: Arc<Record>) {
    match endpoint {
        LinkEndpoint::Receiver(mut receiver) => {
            record
                .links
                .lock()
                .expect("unpoisoned")
                .push((receiver.name().to_owned(), "sender"));
            while let Ok(delivery) = receiver.recv::<Body<Value>>().await {
                let message = delivery.message();
                let received = Received {
                    body: format!("{:?}", delivery.body()),
                    subject: message.properties.as_ref().and_then(|p| p.subject.clone()),
                    to: message
                        .properties
                        .as_ref()
                        .and_then(|p| p.to.as_ref().map(|t| format!("{t:?}"))),
                    message_id: message
                        .properties
                        .as_ref()
                        .and_then(|p| p.message_id.as_ref().map(|id| format!("{id:?}"))),
                    durable: message.header.as_ref().map(|h| h.durable),
                    application_properties: message
                        .application_properties
                        .as_ref()
                        .map(|p| format!("{p:?}")),
                    whole: format!("{message:?}"),
                };
                record.received.lock().expect("unpoisoned").push(received);
                let answered = match &plan.answer {
                    Answer::Accept => receiver.accept(&delivery).await,
                    Answer::Reject(why) => {
                        let error =
                            AmqpFailure::new(AmqpError::NotAllowed, Some((*why).to_owned()), None);
                        receiver.reject(&delivery, error).await
                    }
                    Answer::Release => receiver.release(&delivery).await,
                    Answer::Modify {
                        delivery_failed,
                        undeliverable_here,
                    } => {
                        let modified = Modified {
                            delivery_failed: Some(*delivery_failed),
                            undeliverable_here: Some(*undeliverable_here),
                            message_annotations: None,
                        };
                        receiver.modify(&delivery, modified).await
                    }
                    Answer::Hold => Ok(()),
                };
                if answered.is_err() {
                    break;
                }
            }
        }
        LinkEndpoint::Sender(mut sender) => {
            record
                .links
                .lock()
                .expect("unpoisoned")
                .push((sender.name().to_owned(), "receiver"));
            for text in &plan.to_send {
                let outcome = sender.send(text.clone()).await;
                record
                    .outcomes
                    .lock()
                    .expect("unpoisoned")
                    .push(format!("{outcome:?}"));
            }
            if plan.keep_open {
                // Until the test is over and the task is aborted.
                std::future::pending::<()>().await;
            }
            let _ = sender.close().await;
        }
    }
}
