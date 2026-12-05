//! Handle pointers and the pointer arguments every export validates
//! (docs/c/README.md R5, R7): the core's.

pub(crate) use weida_c_core::handle::{
    CText, borrow, bytes, cstr, into_handle, names, out_ptr, release, share, text_out, write_out,
};
