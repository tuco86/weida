//! The one implementation behind every handle whose calls are tries on the
//! caller's thread (docs/c/README.md R3a, R4, R11): the core's, with weida's
//! errors.

use crate::error::Weida;

pub(crate) type Tried<S> = weida_c_core::Tried<S, Weida>;
