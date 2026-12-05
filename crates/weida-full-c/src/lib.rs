//! `libweida_full`: weida and every protocol library in one native library.
//!
//! It exports `weida_*` and every `weida_<p>_*`, the same functions as
//! `libweida` and each `libweida_<p>`, with the shared machinery
//! (`weida-c-core`) compiled once. There is no code here: each `use` below
//! only makes sure the crate is linked, so that its `#[no_mangle]` exports
//! reach the library.
//!
//! Adding a protocol is one dependency line in `Cargo.toml`, one `use` here,
//! and one entry in `header.sh`; `smoke.sh` gets a block for its smoke.

// Anonymous imports: the crates are referenced, never called.
use weida as _;
use weida_amqp as _;
use weida_http as _;
use weida_mqtt as _;
use weida_nats as _;
use weida_nng as _;
use weida_zmq as _;
use weida_zz_full_link as _;
