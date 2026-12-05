//! The broker the C smoke (`tests/c/smoke.c`) talks to: the same loopback
//! broker the integration tests use, started by `smoke.sh`. It prints the
//! port it listens on as one line and serves until it is killed.

#[path = "../tests/io/broker.rs"]
mod broker;

fn main() {
    let broker = broker::Broker::start(broker::Plan::Serve);
    println!("{}", broker.port());
    loop {
        std::thread::park();
    }
}
