//! The C ABI of `weida-nng`: `libweida_nng` and `weida_nng.h`, the nanomsg
//! Scalability Protocols for every language.
//!
//! The rules every function follows are R1 to R13 of `docs/c/README.md`,
//! with `weida_nng_` in place of `weida_`; this library's own tables (errors,
//! constants, the pipe-event queue) are `docs/c/nng.md`, and what of the Rust
//! crate is mapped, refused or absent is `docs/libraries/nng-c.md`. How the
//! crate is built, and what the other protocol crates copy from it, is
//! `docs/c/implementing.md`.
//!
//! One module per area of the Rust crate, one opaque struct per handle type,
//! named exactly as its C type (R1):
//!
//! | Module | Rust | Handles |
//! | --- | --- | --- |
//! | `error` | `Error` | the `Nng` marker and the `WEIDA_NNG_E*` codes |
//! | `machinery` | | version, `strerror`, last error, `poll` |
//! | `values` | the enumerations and numbers | constants only |
//! | `context` | `Context`, `ContextConfig` | `weida_nng_context`, `weida_nng_context_config`, `weida_nng_context_shutdown_op` |
//! | `options` | `SocketOptions`, `EndpointOptions`, `PipeConfig` | `weida_nng_socket_options`, `weida_nng_endpoint_options`, `weida_nng_pipe_config` |
//! | `tls` | `TlsConfig` | `weida_nng_tls_config` |
//! | `message` | `Message` | `weida_nng_message` |
//! | `endpoint` | `Endpoint`, `Dialer`, `Listener` | `weida_nng_endpoint`, `weida_nng_dialer`, `weida_nng_listener` |
//! | `pipe` | `PipeInfo`, `PipeCallback` | `weida_nng_pipe_info`, `weida_nng_pipe_infos`, `weida_nng_pipe_queue`, `weida_nng_pipe_event` |
//! | `protocol` | `PROTOCOLS`, `OPTIONS` | functions only |
//! | `reqrep` | `ReqSocket`, `ReqCtx`, `RepSocket`, `RepCtx` | `weida_nng_req_socket`, `weida_nng_req_ctx`, `weida_nng_rep_socket`, `weida_nng_rep_ctx` and their ops |
//! | `pipeline` | `PushSocket`, `PullSocket` | `weida_nng_push_socket`, `weida_nng_pull_socket` |
//! | `pubsub` | `PubSocket`, `SubSocket` | `weida_nng_pub_socket`, `weida_nng_sub_socket`, `weida_nng_subscriptions` |
//! | `pair` | `Pair0Socket`, `Pair1Socket` | `weida_nng_pair0_socket`, `weida_nng_pair1_socket` |
//! | `survey` | `SurveyorSocket`, `SurveyorCtx`, `RespondentSocket`, `RespondentCtx` | `weida_nng_surveyor_socket`, `weida_nng_surveyor_ctx`, `weida_nng_respondent_socket`, `weida_nng_respondent_ctx` |
//! | `bus` | `BusSocket` | `weida_nng_bus_socket` |
//! | `raw` | `RawSocket`, `device` | `weida_nng_raw_socket`, `weida_nng_device_op` |
//!
//! `socket` and `gate` are private helpers: the code the socket modules'
//! exports delegate to, and the pipe-event queue's channel.

// R1: each opaque type is a struct named exactly like its C name, so
// cbindgen needs no rename table.
#![allow(non_camel_case_types)]

mod bus;
mod context;
mod endpoint;
mod error;
mod gate;
mod machinery;
mod message;
mod op;
mod options;
mod pair;
mod pipe;
mod pipeline;
mod protocol;
mod pubsub;
mod raw;
mod reqrep;
mod socket;
mod survey;
#[cfg(test)]
mod testing;
mod tls;
mod values;

pub use bus::*;
pub use context::*;
pub use endpoint::*;
pub use error::*;
pub use machinery::*;
pub use message::*;
pub use options::*;
pub use pair::*;
pub use pipe::*;
pub use pipeline::*;
pub use protocol::*;
pub use pubsub::*;
pub use raw::*;
pub use reqrep::*;
pub use survey::*;
pub use tls::*;
pub use values::*;
