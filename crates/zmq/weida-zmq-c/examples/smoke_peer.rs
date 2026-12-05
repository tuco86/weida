//! The peer the C smoke (`tests/c/smoke.c`) talks to: a REP socket of the
//! independent `zeromq` crate (zmq.rs) that answers every request with
//! `echo: ` and the request, so the smoke measures the library against
//! another implementation of ZMTP, over loopback. Started by `smoke.sh`; it
//! prints the port it listens on as one line and serves until it is killed.

use zeromq::{Socket, SocketRecv, SocketSend, ZmqMessage};

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        // zmq.rs binds a concrete port, so one the OS picked is probed first.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .expect("a free port")
            .local_addr()
            .expect("an address")
            .port();
        let mut rep = zeromq::RepSocket::new();
        rep.bind(&format!("tcp://127.0.0.1:{port}"))
            .await
            .expect("zmq.rs binds");
        println!("{port}");
        loop {
            let request = rep.recv().await.expect("a request");
            let mut answer = b"echo: ".to_vec();
            answer.extend_from_slice(request.get(0).expect("a frame"));
            rep.send(ZmqMessage::from(answer)).await.expect("a reply");
        }
    });
}
