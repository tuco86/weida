# WP-13: libweida_amqp

Read [WP-10](WP-10-protocol-c-common.md) and the reference crate of WP-11 first.

## The library

`crates/amqp/weida-amqp`: an AMQP 1.0 client. Features `default = ["tls"]`; no blocking facade.
Parity document `docs/libraries/amqp.md` (complete).

Surface (about 40 own types plus about 20 codec types in signatures, 110 `pub fn`):

- `Connection::connect(&Exec, host, port, options)` (`connection.rs:342`), `connect_tls`
  (:367), `establish` (:435), `begin` (:559); `state()`, `closed()`.
- `Session::attach` (`session.rs:213`); `SessionEvent::Ended` (:131).
- `Link` (`link.rs:471-1096`): `send`, `send_payload`, `next_event`, `next_delivery`,
  `settled` (`&mut`: tries under the lock), `grant_credit`, `drain`, `stop`, `accept`,
  `reject`, `release`, `modify`, `settle`, `detach`, `credit`, `unsettled`, `negotiated`;
  `LinkEvent {Delivery, Outcome, Flow, Detached}` (:275).
- Options: `ConnectionOptions` (14 fields, `options.rs:226`), `SessionOptions` (5),
  `LinkOptions` (10), `Source` (10, `terminus.rs:172`), `Target` (6), `Sasl {None, Anonymous,
  Plain, External}`, `TlsMode {None, Layered, Direct}`.
- Values: `Delivery`, `Sent`, `Outcome`, `Pending`, `Settlement`, `Credit`, `Windows`,
  `Condition`, `OwnedValue` (encoded bytes, `owned.rs:34-73`).
- Codec types in signatures: `Message<'a>` (header, 13 `Properties` fields, body),
  `MessageId`, `Value`, `Described`, `DeliveryState`, `Role`, settle modes, `Limits`.
- Errors: 17 client variants plus 28 AMQP conditions: the condition is a record field.

## Decisions this package makes

- **AMQP values at the C boundary.** The PyO3 binding stopped at bytes. Decide, and write into
  the parity document, how a C caller builds a message: proposed, a message builder handle with
  setters for header, properties and application properties of scalar types, a body as bytes or
  as an encoded AMQP value (bytes the caller encodes), and `OwnedValue` terminus fields
  (filters, dynamic node properties, default outcome) as encoded bytes. Anything richer is
  refused with a reason.
- No listener: the library has none.

## Tests

The fe2o3 interop (`tests/io/interop_fe2o3.rs`, always run) shows a peer exists in-process; the
C smoke drives `examples/fe2o3_peer.rs` or the scripted peer the Rust unit tests use.
