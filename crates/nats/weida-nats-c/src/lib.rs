//! The C ABI of `weida-nats`: `libweida_nats` and `weida_nats.h`, a Core NATS
//! client for every language.
//!
//! The rules every function follows are R1 to R13 of `docs/c/README.md`,
//! with `weida_nats_` in place of `weida_`; this library's own tables
//! (errors, constants, the nonce queue) are `docs/c/nats.md`, and what of the
//! Rust crate is mapped, refused or absent is `docs/libraries/nats-c.md`. How
//! the crate is built, and what the other protocol crates copy from it, is
//! `docs/c/implementing.md`.
//!
//! One module per area of the Rust crate, one opaque struct per handle type,
//! named exactly as its C type (R1):
//!
//! | Module | Rust | Handles |
//! | --- | --- | --- |
//! | `error` | `Error` | the `Nats` marker and the `WEIDA_NATS_E*` codes |
//! | `machinery` | | version, `strerror`, last error, `poll` |
//! | `values` | `options` constants, the enumerations | constants only |
//! | `context` | `Exec` | `weida_nats_context` |
//! | `tls` | the `rustls::ClientConfig` | `weida_nats_tls_client` |
//! | `options` | `ConnectionOptions`, `Credentials` | `weida_nats_connection_options` |
//! | `nonce` | `Signer` | `weida_nats_nonce_queue`, `weida_nats_nonce_request` |
//! | `connection` | `Connection` | `weida_nats_connection` and its ops |
//! | `info` | `RemoteInfo`, `State` | `weida_nats_info`, `weida_nats_state` |
//! | `message` | `Message`, `OwnedHeaders` | `weida_nats_message`, `weida_nats_header_block`, `weida_nats_headers`, `weida_nats_replies` |
//! | `subscription` | `Subscription` | `weida_nats_subscription` |
//! | `refusal` | `Refusal`, `Refusals` | `weida_nats_refusal`, `weida_nats_refusals` |
//! | `subject` | `subject` | functions only |

// R1: each opaque type is a struct named exactly like its C name, so
// cbindgen needs no rename table.
#![allow(non_camel_case_types)]

mod connection;
mod context;
mod error;
mod info;
mod machinery;
mod message;
mod nonce;
mod op;
mod options;
mod refusal;
mod subject;
mod subscription;
mod tls;
mod values;

pub use connection::*;
pub use context::*;
pub use error::*;
pub use info::*;
pub use machinery::*;
pub use message::*;
pub use nonce::*;
pub use options::*;
pub use refusal::*;
pub use subject::*;
pub use subscription::*;
pub use tls::*;
pub use values::*;
