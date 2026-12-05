//! One guard for every crate that may write `unsafe`, and for every crate that
//! says nothing about it.
//!
//! Most crates here inherit `unsafe_code = "forbid"` from the workspace lint
//! table and are done. The C ABI crates (`weida-c`, `weida-c-core`, every
//! `weida-<p>-c`, `weida-full-c`) and `weida-winpipe`, the Win32 FFI crate,
//! write `unsafe` by hand on purpose; their manifests narrow the lint to
//! `unsafe_op_in_unsafe_fn`. This test pins that set, so a crate cannot join
//! it unnoticed.
//!
//! The shape matters more than the coverage. This is **one test that walks the
//! manifests** rather than a copy per crate, so a crate added tomorrow is
//! covered by the fact of existing: nobody has to remember to copy a file. The
//! same walk catches the other way a guarantee goes quiet — a crate whose
//! manifest says *nothing*, which permits `unsafe` by default and claims
//! nothing at all.
//!
//! Two deliberate exclusions:
//!
//! * **`fuzz/` crates.** Each declares its own `[workspace]`, so no
//!   workspace-wide build ever compiles them and no workspace lint applies;
//!   their manifests are `cargo-fuzz`'s shape rather than this repository's.
//! * **Generated code and dependencies.** The walk reads `src` only.

use std::fs;
use std::path::{Path, PathBuf};

/// What a manifest says about `unsafe`.
#[derive(Debug, PartialEq, Eq)]
enum Stance {
    Forbid,
    Allow,
    /// Forbids only `unsafe_op_in_unsafe_fn`: the Win32 FFI crate.
    Ffi,
    Silent,
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("the workspace root is two directories up from this crate")
}

/// Every crate manifest under `crates/`, excluding the self-contained `fuzz`
/// workspaces.
fn manifests(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![root.join("crates")];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).expect("a readable directory") {
            let path = entry.expect("a readable directory entry").path();
            if path.is_dir() {
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                if name == "target" || name == "fuzz" {
                    continue;
                }
                stack.push(path);
            } else if path.file_name().is_some_and(|name| name == "Cargo.toml") {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

/// Whether a manifest opts into the workspace lint table (`[lints]` followed
/// by `workspace = true`).
fn inherits_workspace_lints(text: &str) -> bool {
    let mut lines = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'));
    while let Some(line) = lines.next() {
        if line == "[lints]" {
            return lines.next() == Some("workspace = true");
        }
    }
    false
}

fn stance(manifest: &Path) -> Stance {
    let text = fs::read_to_string(manifest).expect("a readable manifest");
    let root = fs::read_to_string(workspace_root().join("Cargo.toml")).expect("the root manifest");
    if text.contains(r#"unsafe_code = "allow""#) {
        Stance::Allow
    } else if text.contains(r#"unsafe_code = "forbid""#)
        || (inherits_workspace_lints(&text) && root.contains(r#"unsafe_code = "forbid""#))
    {
        Stance::Forbid
    } else if text.contains(r#"unsafe_op_in_unsafe_fn = "forbid""#) {
        Stance::Ffi
    } else {
        Stance::Silent
    }
}

/// Every `.rs` file under `dir`, recursively, so a module in a subdirectory is
/// checked as well.
fn sources(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.expect("a readable directory entry").path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

/// Lines that write `unsafe` by hand, as `path:line: text`.
///
/// Line comments are skipped because the word appears in prose, and a doc
/// comment is not code.
fn hand_written_unsafe(file: &Path) -> Vec<String> {
    let source = fs::read_to_string(file).expect("readable Rust source");
    let mut offenders = Vec::new();
    for (number, line) in source.lines().enumerate() {
        let code = line.trim_start();
        if code.starts_with("//") {
            continue;
        }
        if code.contains("unsafe ") || code.contains("unsafe{") {
            offenders.push(format!("{}:{}: {}", file.display(), number + 1, code));
        }
    }
    offenders
}

/// The crates that write `unsafe` by hand on purpose: the C ABI crates, whose
/// every export is an `unsafe extern "C" fn`, and the Win32 FFI crate. Their
/// manifests narrow the lint to `unsafe_op_in_unsafe_fn` instead of forbidding
/// `unsafe_code`.
const FFI_CRATES: &[&str] = &[
    "weida-amqp-c",
    "weida-c",
    "weida-c-core",
    "weida-full-c",
    "weida-http-c",
    "weida-mqtt-c",
    "weida-nats-c",
    "weida-nng-c",
    "weida-winpipe",
    "weida-zmq-c",
];

/// The set of crates that may write `unsafe` is the FFI set above and no
/// other: no manifest allows it by name, and any new crate that narrows the
/// lint without being listed here fails this test.
#[test]
fn only_the_ffi_crates_may_write_unsafe() {
    let root = workspace_root();
    let mut ffi = Vec::new();
    for manifest in manifests(&root) {
        let name = package_name(&manifest);
        match stance(&manifest) {
            Stance::Allow => panic!("{name} sets `unsafe_code = \"allow\"`"),
            Stance::Ffi => ffi.push(name),
            Stance::Forbid | Stance::Silent => {}
        }
    }
    ffi.sort();
    assert_eq!(ffi, FFI_CRATES, "the crates that narrow the unsafe lint");
}

/// The package name of a manifest.
fn package_name(manifest: &Path) -> String {
    let text = fs::read_to_string(manifest).expect("a readable manifest");
    text.lines()
        .find_map(|line| {
            line.trim()
                .strip_prefix("name = \"")
                .and_then(|rest| rest.strip_suffix('"'))
        })
        .expect("a package name")
        .to_owned()
}

/// Every crate that does not narrow the lint forbids `unsafe_code`, and so
/// writes none by hand. The lint itself enforces that at compile time; this
/// walk checks the source text as well, so a `#![allow(unsafe_code)]` inside
/// a crate cannot slip through.
#[test]
fn no_forbidding_crate_writes_any_by_hand() {
    let root = workspace_root();
    let mut scanned = 0usize;
    let mut offenders = Vec::new();
    for manifest in manifests(&root) {
        if stance(&manifest) != Stance::Forbid {
            continue;
        }
        let src = manifest
            .parent()
            .expect("a manifest has a directory")
            .join("src");
        for file in sources(&src) {
            scanned += 1;
            offenders.extend(hand_written_unsafe(&file));
        }
    }

    assert!(
        scanned > 0,
        "no Rust source was scanned, so nothing was checked"
    );
    assert!(
        offenders.is_empty(),
        "unsafe is written by hand in crates that forbid it:\n{}",
        offenders.join("\n")
    );
}

/// The other way the guarantee goes quiet: a manifest that says nothing.
///
/// `unsafe_code` defaults to `allow`, so a crate with no `[lints.rust]` stance
/// permits hand-written `unsafe` and claims nothing — which is worse than the
/// six above, because there is no comment to falsify. Every crate in this
/// tree takes a position; this is what keeps that true as crates are added.
#[test]
fn every_crate_takes_a_position_on_unsafe() {
    let root = workspace_root();
    let silent: Vec<PathBuf> = manifests(&root)
        .into_iter()
        .filter(|manifest| stance(manifest) == Stance::Silent)
        .collect();
    assert!(
        silent.is_empty(),
        "these manifests neither forbid nor allow `unsafe_code`, so they permit it by \
         default and say nothing:\n{}",
        silent
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>()
            .join("\n")
    );
}
