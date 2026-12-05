//! The C ABI of `weida-http`: `libweida_http` and `weida_http.h`, an HTTP/1.1,
//! HTTP/2 and HTTP/3 client and server for every language.
//!
//! The rules every function follows are R1 to R13 of `docs/c/README.md`,
//! with `weida_http_` in place of `weida_`; this library's own tables
//! (errors, constants, bodies, the server) are `docs/c/http.md`, and what of
//! the Rust crate is mapped, refused or absent is
//! `docs/libraries/http-c.md`. How the crate is built, and what the other
//! protocol crates copy from it, is `docs/c/implementing.md`.
//!
//! One module per area of the Rust crate, one opaque struct per handle type,
//! named exactly as its C type (R1):
//!
//! | Module | Rust | Handles |
//! | --- | --- | --- |
//! | `error` | `Error` | the `Http` marker and the `WEIDA_HTTP_E*` codes |
//! | `machinery` | | version, `strerror`, last error, `poll` |
//! | `values` | `Protocol`, `Version`, `Scheme`, `Status`, `Limits::DEFAULT` | constants and the status predicates |
//! | `context` | (the executor) | `weida_http_context` |
//! | `tls` | the rustls configurations | `weida_http_tls_client`, `weida_http_tls_server` |
//! | `fields` | `Fields` | `weida_http_fields`, `weida_http_field_list` |
//! | `url` | `Url` | `weida_http_url` |
//! | `options` | `Limits`, `ClientOptions`, `ServerOptions` | `weida_http_limits`, `weida_http_client_options`, `weida_http_server_options` |
//! | `client` | `Client` | `weida_http_client` and its ops |
//! | `request` | `OpenRequest` | `weida_http_open_request` and its ops |
//! | `response` | `Response` | `weida_http_response` |
//! | `body` | `BodyReader`, `BodyWriter` | `weida_http_body_reader`, `weida_http_body_writer` and their ops |
//! | `server` | `Server` | `weida_http_server` and its ops |
//! | `exchange` | `Exchange`, `Responder` | `weida_http_exchange`, `weida_http_responder` and their ops |
//! | `output` | | `weida_http_text`, `weida_http_chunk` |

// R1: each opaque type is a struct named exactly like its C name, so
// cbindgen needs no rename table.
#![allow(non_camel_case_types)]

mod body;
mod client;
mod context;
mod error;
mod exchange;
mod fields;
mod machinery;
mod op;
mod options;
mod output;
mod request;
mod response;
mod server;
mod tls;
mod url;
mod values;

pub use body::*;
pub use client::*;
pub use context::*;
pub use error::*;
pub use exchange::*;
pub use fields::*;
pub use machinery::*;
pub use options::*;
pub use output::*;
pub use request::*;
pub use response::*;
pub use server::*;
pub use tls::*;
pub use url::*;
pub use values::*;
