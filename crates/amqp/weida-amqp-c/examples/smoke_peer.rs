//! The peer the C smoke (`tests/c/smoke.c`) talks to: the same loopback peer
//! the integration tests use, started by `smoke.sh`. It serves the two links
//! the smoke attaches (one it sends on, one it reads from), prints the port it
//! listens on as one line, and serves until it is killed.

#[path = "../tests/io/peer.rs"]
mod peer;

fn main() {
    let peer = peer::Peer::start(peer::Plan {
        links: 2,
        to_send: vec!["from the peer".to_owned()],
        ..peer::Plan::serve()
    });
    println!("{}", peer.port());
    loop {
        std::thread::park();
    }
}
