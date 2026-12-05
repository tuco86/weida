# weida-nng

An implementation of the nanomsg Scalability Protocols in Rust: sockets, endpoints and pipes over the codec [weida-sp](https://crates.io/crates/weida-sp), on the reactor of [weida-runtime](https://crates.io/crates/weida-runtime). It depends on neither `weida` nor its protocol and runs on the caller's Tokio runtime.

| Feature | Default | Adds |
| --- | --- | --- |
| `blocking` | no | A synchronous facade over the async API |
| `nng-interop` | no | Tests against a system libnng (needs the library at run time) |

## Learn more

- [Website](https://weida.doodleshnookie.net/)
- [API documentation](https://docs.rs/weida-nng)
- [Repository](https://github.com/tuco86/weida)

Status: alpha; breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
