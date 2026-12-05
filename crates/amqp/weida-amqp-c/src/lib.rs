//! The C ABI of `weida-amqp`: `libweida_amqp` and `weida_amqp.h`, an AMQP 1.0
//! client for every language.
//!
//! The rules every function follows are R1 to R13 of `docs/c/README.md`,
//! with `weida_amqp_` in place of `weida_`; this library's own tables
//! (errors, constants, messages, the link and session handles) are
//! `docs/c/amqp.md`, and what of the Rust crate is mapped, refused or absent
//! is `docs/libraries/amqp-c.md`. How the crate is built, and what the other
//! protocol crates copy from it, is `docs/c/implementing.md`.
//!
//! One module per area of the Rust crate, one opaque struct per handle type,
//! named exactly as its C type (R1):
//!
//! | Module | Rust | Handles |
//! | --- | --- | --- |
//! | `error` | `Error` | the `Amqp` marker and the `WEIDA_AMQP_E*` codes |
//! | `machinery` | | version, `strerror`, last error, `poll` |
//! | `values` | the enumerations and bounds | constants only |
//! | `context` | `Exec` | `weida_amqp_context` |
//! | `tls` | the rustls `ClientConfig` | `weida_amqp_tls_client` |
//! | `options` | `ConnectionOptions`, `SessionOptions`, `LinkOptions` | `weida_amqp_connection_options`, `weida_amqp_session_options`, `weida_amqp_link_options` |
//! | `terminus` | `Source`, `Target` | `weida_amqp_source`, `weida_amqp_target` |
//! | `condition` | `Condition` | `weida_amqp_condition` |
//! | `message` | `Message`, `Delivery`, `Sent` | `weida_amqp_message`, `weida_amqp_delivery`, `weida_amqp_sent`, `weida_amqp_bytes` |
//! | `settlement` | `Outcome`, `Pending` | `weida_amqp_outcome`, `weida_amqp_pending`, `weida_amqp_unsettled` |
//! | `credit`, `window` | `Credit`, `Windows` | `weida_amqp_credit`, `weida_amqp_windows` |
//! | `connection` | `Connection`, `RemoteOpen`, `State` | `weida_amqp_connection`, `weida_amqp_remote_open`, `weida_amqp_state` and their ops |
//! | `session` | `Session` | `weida_amqp_session`, `weida_amqp_session_state`, `weida_amqp_session_event` and their ops |
//! | `link` | `Link`, `Negotiated`, `LinkEvent` | `weida_amqp_link`, `weida_amqp_link_state`, `weida_amqp_negotiated`, `weida_amqp_link_event` and their ops |
//! | `held` | | the shared value behind a link and a session (private) |
//! | `texts` | | the strings a getter hands out (private) |

// R1: each opaque type is a struct named exactly like its C name, so
// cbindgen needs no rename table.
#![allow(non_camel_case_types)]

mod condition;
mod connection;
mod context;
mod credit;
mod error;
mod held;
mod link;
mod machinery;
mod message;
mod op;
mod options;
mod session;
mod settlement;
mod terminus;
mod texts;
mod tls;
mod values;
mod window;

pub use condition::*;
pub use connection::*;
pub use context::*;
pub use credit::*;
pub use error::*;
pub use link::*;
pub use machinery::*;
pub use message::*;
pub use options::*;
pub use session::*;
pub use settlement::*;
pub use terminus::*;
pub use tls::*;
pub use values::*;
pub use window::*;
