//! The one implementation behind every pending operation: the core's, with
//! weida's errors (docs/c/README.md R3b, R11).

use crate::error::Weida;

pub(crate) type Op<T> = weida_c_core::Op<T, Weida>;
