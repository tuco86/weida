//! The C ABI of `weida-mqtt`: `libweida_mqtt` and `weida_mqtt.h`, an MQTT 5.0
//! client for every language.
//!
//! The rules every function follows are R1 to R13 of `docs/c/README.md`,
//! with `weida_mqtt_` in place of `weida_`; this library's own tables
//! (errors, constants, the authentication queue) are `docs/c/mqtt.md`, and
//! what of the Rust crate is mapped, refused or absent is
//! `docs/libraries/mqtt-c.md`. How the crate is built, and what the other
//! protocol crates copy from it, is `docs/c/implementing.md`.
//!
//! One module per area of the Rust crate, one opaque struct per handle type,
//! named exactly as its C type (R1):
//!
//! | Module | Rust | Handles |
//! | --- | --- | --- |
//! | `error` | `Error` | the `Mqtt` marker and the `WEIDA_MQTT_E*` codes |
//! | `machinery` | | version, `strerror`, last error, `poll` |
//! | `values` | the codec's enumerations | constants only |
//! | `context` | `Context` | `weida_mqtt_context` |
//! | `tls` | `TlsOptions` | `weida_mqtt_tls_client` |
//! | `limits` | `Limits`, `ServerLimits` | `weida_mqtt_limits`, `weida_mqtt_server_limits` |
//! | `options` | `ConnectOptions`, `WillMessage` | `weida_mqtt_connect_options`, `weida_mqtt_will` |
//! | `message` | `Message`, `Delivery` | `weida_mqtt_message`, `weida_mqtt_delivery` |
//! | `topic` | the topic helpers | `weida_mqtt_shared` |
//! | `subscription` | `Subscription`, `Subscriptions` | `weida_mqtt_subscription`, `weida_mqtt_subscriptions` |
//! | `session` | `Session` | `weida_mqtt_session` |
//! | `auth` | `Authenticator` | `weida_mqtt_auth_queue`, `weida_mqtt_auth_request` |
//! | `client` | `Client` | `weida_mqtt_client` and its ops |
//! | `events` | `Events`, `Event` | `weida_mqtt_events`, `weida_mqtt_event` |
//! | `output` | | `weida_mqtt_reason_codes`, `weida_mqtt_text` |

// R1: each opaque type is a struct named exactly like its C name, so
// cbindgen needs no rename table.
#![allow(non_camel_case_types)]

mod auth;
mod builder;
mod client;
mod context;
mod error;
mod events;
mod limits;
mod machinery;
mod message;
mod op;
mod options;
mod output;
mod session;
mod subscription;
mod tls;
mod topic;
mod values;

pub use auth::*;
pub use client::*;
pub use context::*;
pub use error::*;
pub use events::*;
pub use limits::*;
pub use machinery::*;
pub use message::*;
pub use options::*;
pub use output::*;
pub use session::*;
pub use subscription::*;
pub use tls::*;
pub use topic::*;
pub use values::*;
