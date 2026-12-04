# 0048 — TLS crypto on aws-lc-rs

- **Status:** accepted
- **Date:** 2026-12-04
- **Related:** [0008](0008-session-identity.md); [0044](0044-weida-http.md);
  [0046](0046-how-each-language-binds-libweida.md);
  [IMPLEMENTATION.md](../IMPLEMENTATION.md) "Identity and trust decisions"

## 1. The question

rustls 0.23.48 deprecates `rustls::crypto::ring::default_provider` with the note "no support for
post-quantum algorithms". weida named the *ring* provider in every place it builds a TLS
configuration: `weida`'s QUIC transport, `weida-nng`'s `tls+tcp`, `weida-openbao`'s HTTPS client,
two test helpers. It also used *ring* directly for the SHA-256 of a fingerprint. Under
`-D warnings` the deprecation fails the gate.

So the question is: **which cryptographic backend weida's TLS runs on.**

## 2. The evidence

**What the providers offer.** The *ring* provider exchanges keys over X25519, P-256 and P-384
only. The aws-lc-rs provider's default groups are X25519MLKEM768, P-384, X25519 and P-256, in that
order (`rustls::crypto::aws_lc_rs::DEFAULT_KX_GROUPS`). A key exchange is what a recorded
handshake loses to a future quantum computer, so the exchange is what has to change now. The
signatures can wait until the certificates that use them exist.

**What the hybrid costs on the wire.** An X25519MLKEM768 key share is 1216 bytes from the client
(an ML-KEM-768 encapsulation key of 1184 plus 32) and 1120 from the server (a ciphertext of 1088
plus 32). A QUIC ClientHello therefore spans two Initial datagrams instead of one. A peer that does
not offer the hybrid negotiates one of the classical groups both sides support, so a peer still on
*ring* keeps connecting.

**What aws-lc-rs costs to build.** A non-FIPS build (`aws-lc-sys`) needs a C compiler and nothing
else: no CMake, no bindgen and no Go, because the bindings are pregenerated
([aws-lc-rs README](https://github.com/aws/aws-lc-rs/blob/main/aws-lc-rs/README.md),
[platform support](https://aws.github.io/aws-lc-rs/platform_support.html)). Windows x86-64 also
needs NASM, or the crate's prebuilt NASM objects, which rustls's `aws_lc_rs` feature enables. *ring*
already compiled C and assembly through the `cc` crate, so every job that built weida already has
the compiler. Every target weida builds is on the supported list: Linux amd64 and arm64, macOS,
iOS and its simulator, Windows x86-64 MSVC, and the four Android ABIs of
[0046](0046-how-each-language-binds-libweida.md).

**What avoids C altogether.** Only third-party providers, which rustls lists as "not evaluated by
the Rustls maintainers" ([PROVIDERS.md](https://github.com/rustls/rustls/blob/main/PROVIDERS.md)):
`rustls-pure` speaks TLS 1.3 only, and AMQP, NNG and HTTP need TLS 1.2; `rustls-rustcrypto` calls
itself experimental; graviola covers x86-64 and aarch64 only, which leaves two Android ABIs out.

## 3. The options

1. **Keep *ring*** and acknowledge the deprecation at the five sites. Loses post-quantum key
   exchange, and keeps weida on the provider rustls has announced it is leaving.
2. **Hold rustls at 0.23.46** in the lockfile. Loses every later rustls fix, and the advisory
   floors on the workspace's rustls entry show those arrive.
3. **aws-lc-rs.** Loses a smaller C library and a shorter clean build, and links AWS-LC into every
   binding's native library.
4. **A pure-Rust third-party provider.** Loses TLS 1.2 or platforms (§2), on code nobody in the
   rustls project has evaluated.

## 4. The decision

**aws-lc-rs is the one cryptographic backend of every TLS stack in the workspace,** on its default
provider:

- `quinn` with `runtime-tokio`, `bloom` and `rustls-aws-lc-rs` only: of its defaults, `rustls-ring`
  is replaced, and `platform-verifier` (the OS trust store, which weida's own pin and anchor
  verification never consults) and `log` (a bridge into the `log` crate, which nothing here
  uses) are dropped; `tokio-rustls` and `rustls` with `aws_lc_rs`, `rcgen` with `aws_lc_rs`;
- `aws-lc-rs::digest` for the fingerprint's SHA-256, where *ring* was, and `rustls-webpki` without
  a backend of its own, since weida only parses an SPKI with it;
- `default_provider()` unchanged, so the key exchange groups are rustls's defaults and follow
  rustls's updates.

No FIPS build: it would need CMake and Go, and nobody has asked for it. *ring* leaves every build,
tests included: the one interop peer that pulled it, `async-nats`, takes its `aws-lc-rs` feature
instead, and the lockfile keeps it only as `quinn-proto`'s dependency on `wasm32-unknown-unknown`,
a target weida does not build. `weida-nng` names the provider as `weida` does, rather than taking
the rustls process default, which a downstream build with a second rustls backend leaves
undecided.

### 4.1 The rule for the next such choice

A dependency choice is decided by **whether a consumer can see it**:

- **Invisible at the API**: the crypto provider, a dependency's cargo features, an internal
  crate. weida follows the upstream default and records the choice once; a later move of the
  upstream default is followed the same way, without a new note. This note is one of these: no
  language package changed for it.
- **Visible downstream**: what a binding, a caller or a peer sees, such as key types, protocol
  versions, wire behaviour and the public API. Decided deliberately, in a note of its own.

Either way a feature that weida does not use is not enabled: following a default means its
choice of implementation, not every optional part it switches on.

So the open questions near this one sort themselves. Dropping TLS 1.2 from the foreign-protocol
libraries is visible (a broker that speaks only 1.2 can no longer be reached), so it needs its own
decision; weida's own transport is QUIC and therefore TLS 1.3 only already. A provider without C,
such as graviola from rustls's original author, becomes the choice when rustls makes it its
default, or by a note of its own before that.

## 5. Follow-ups

None.
