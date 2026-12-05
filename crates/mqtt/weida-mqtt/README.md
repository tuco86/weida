# weida-mqtt

An MQTT 5.0 client in Rust: connection, session, QoS and subscriptions over the codec [weida-mqtt-codec](https://crates.io/crates/weida-mqtt-codec), on the reactor of [weida-runtime](https://crates.io/crates/weida-runtime). It depends on neither `weida` nor its protocol and runs on the caller's Tokio runtime.

| Feature | Default | Adds |
| --- | --- | --- |
| `tls` | yes | `mqtts` through rustls |
| `blocking` | no | A synchronous facade over the async API |

## Learn more

- [Website](https://weida.doodleshnookie.net/)
- [API documentation](https://docs.rs/weida-mqtt)
- [Repository](https://github.com/tuco86/weida)

Status: alpha; breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
