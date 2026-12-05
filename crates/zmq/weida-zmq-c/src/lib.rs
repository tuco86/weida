//! The C ABI of `weida-zmq`: `libweida_zmq` and `weida_zmq.h`, ZeroMQ for
//! every language.
//!
//! The rules every function follows are R1 to R13 of `docs/c/README.md`,
//! with `weida_zmq_` in place of `weida_`; this library's own tables
//! (errors, constants, sockets and threads, the option table) are
//! `docs/c/zmq.md`, and what of the Rust crate is mapped, refused or absent
//! is `docs/libraries/zmq-c.md`. How the crate is built, and what the other
//! protocol crates copy from it, is `docs/c/implementing.md`.
//!
//! One module per area of the Rust crate, one opaque struct per handle type,
//! named exactly as its C type (R1):
//!
//! | Module | Rust | Handles |
//! | --- | --- | --- |
//! | `error` | `Error` | the `Zmq` marker and the `WEIDA_ZMQ_E*` codes |
//! | `machinery` | | version, `strerror`, last error, `poll` |
//! | `values` | enumerations and defaults | constants only |
//! | `held` | | private: a socket behind its lock (`docs/c/zmq.md`, "Sockets and threads") |
//! | `context` | `Context`, `ContextConfig` | `weida_zmq_context`, `weida_zmq_context_config` |
//! | `message` | `Message`, `Multipart` | `weida_zmq_message` |
//! | `endpoint` | `Endpoint` | `weida_zmq_endpoint` |
//! | `options` | `SocketOptions`, `optiontable` | `weida_zmq_socket_options` |

// R1: each opaque type is a struct named exactly like its C name, so
// cbindgen needs no rename table.
#![allow(non_camel_case_types)]

mod context;
mod curve;
mod dealerrouter;
mod endpoint;
mod error;
mod held;
mod identity;
mod machinery;
mod message;
mod monitor;
mod op;
mod options;
mod optionset;
mod output;
mod pair;
mod peers;
mod pipeline;
mod proxy;
mod pubsub;
mod reqrep;
mod split;
mod subscriptions;
#[cfg(test)]
mod testing;
mod upstream;
mod values;
mod xpubxsub;
mod zap;

pub use context::*;
pub use curve::*;
pub use dealerrouter::*;
pub use endpoint::*;
pub use error::*;
pub use identity::*;
pub use machinery::*;
pub use message::*;
pub use monitor::*;
pub use options::*;
pub use optionset::*;
pub use output::*;
pub use pair::*;
pub use peers::*;
pub use pipeline::*;
pub use proxy::*;
pub use pubsub::*;
pub use reqrep::*;
pub use split::*;
pub use subscriptions::*;
pub use upstream::*;
pub use values::*;
pub use xpubxsub::*;
pub use zap::*;
