//! The one implementation behind every pending operation: the core's, with
//! this library's errors (docs/c/README.md R3b, R11).

use crate::error::Nats;

pub(crate) type Op<T> = weida_c_core::Op<T, Nats>;

pub(crate) use weida_c_core::{op_drop, op_fd};
