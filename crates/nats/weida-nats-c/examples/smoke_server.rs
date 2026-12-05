//! The server the C smoke (`tests/c/smoke.c`) talks to: the same loopback
//! server the integration tests use, started by `smoke.sh`. It prints the
//! port it listens on as one line and serves until it is killed.

#[path = "../tests/io/server.rs"]
mod server;

fn main() {
    let server = server::Server::start(server::Plan::Serve);
    println!("{}", server.port());
    loop {
        std::thread::park();
    }
}
