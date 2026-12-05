//! Linker arguments for libweida_full's cdylib that rustc does not pass
//! itself (the same two cases as `crates/weida-c/build.rs`), in a crate of
//! their own.
//!
//! Cargo hands the `rustc-cdylib-link-arg` lines of every build script of
//! the dependencies to the dependent's cdylib, ordered by package name,
//! after its own. `weida-c` and each `weida-<p>-c` name their own library in
//! such a line, and the linkers take the last one: a `libweida_full.dylib`
//! linked with `weida-full-c`'s own build script would be installed as
//! `@rpath/libweida_mqtt.dylib`, and its PDB written over the one of
//! `weida_mqtt.dll`. This crate is named to sort after every `weida-<p>-c`
//! (`weida-zmq-c` is the last), so its lines come last and win. Measured on
//! macOS: a helper named `weida-full-link` sorted between `weida-c` and
//! `weida-mqtt-c`, and the dylib was still installed as `libweida_mqtt`.
//!
//! On Windows the library is `weida_full.dll`, and MSVC's linker writes its
//! PDB beside it as `deps/weida_full.pdb`; rustc passes `/DEBUG` whatever
//! `strip` says, so the PDB is named into this build script's own OUT_DIR.
//!
//! On macOS the dylib's install name is set to `@rpath/libweida_full.dylib`,
//! so that a library linked against it looks beside itself and not at the
//! absolute build path.

use std::path::Path;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    if std::env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
        let out = std::env::var("OUT_DIR").expect("cargo sets OUT_DIR for a build script");
        let pdb = Path::new(&out).join("weida_full.pdb");
        println!("cargo:rustc-cdylib-link-arg=/PDB:{}", pdb.display());
    } else if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rustc-cdylib-link-arg=-Wl,-install_name,@rpath/libweida_full.dylib");
    }
}
