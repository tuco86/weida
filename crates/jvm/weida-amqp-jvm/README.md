# weida-amqp-jvm

An AMQP 1.0 client for the JVM and Android: one JNI library over `libweida_amqp`, the C ABI of
the Rust [weida](https://weida.doodleshnookie.net/) AMQP client, with a Java API on top. It
connects over TCP or TLS (direct `amqps` or layered), authenticates with SASL PLAIN, ANONYMOUS or
EXTERNAL, begins sessions and attaches links, sends messages and completes with the outcome the
peer committed to, receives deliveries under the credit it grants, settles them one by one or by
range, and reports every AMQP error condition by name.

## Install

```kotlin
// Gradle, the JVM
implementation("net.doodleshnookie:weida-amqp-jvm:<version>")
// Gradle, Android (API 24 and up)
implementation("net.doodleshnookie:weida-amqp-jvm-android:<version>")
```

The jar carries its native libraries for Linux x64 and Linux arm64 (Java 17 and up) and extracts
them to a cache directory at first use; the AAR carries them for arm64-v8a, armeabi-v7a, x86_64
and x86. Neither needs a Rust toolchain or a compiler. With `weida-native-full` at the same
version on the class path, this package and `weida-jvm` share one native library.

## Example

```java
import net.doodleshnookie.weida.amqp.*;
import static java.util.concurrent.TimeUnit.SECONDS;

try (Connection connection = Amqp.connect("127.0.0.1", Amqp.PORT, 10, SECONDS);
        Session session = connection.begin(10, SECONDS);
        Link sender = session.attach("orders", Role.SENDER, "/queues/orders", 10, SECONDS);
        Link receiver = session.attach("invoices", Role.RECEIVER, "/queues/invoices", 10, SECONDS)) {
    Outcome outcome = sender.send(Message.text("an order").subject("order").build(), 10, SECONDS);
    // outcome.name(): "accepted", what the peer committed to

    receiver.grantCredit(10, 10, SECONDS);
    for (Delivery delivery : receiver) {
        System.out.println(delivery.body());
        receiver.accept(delivery.deliveryId(), 10, SECONDS);
        break;
    }
    connection.close(10, SECONDS);
}
```

Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture` (cancelling it
cancels the operation) and `x(.., timeout, unit)` blocks for it. `close()` of a handle releases
it; the AMQP close is `closeAsync()` and `close(timeout, unit)`, said first. Values are built
with builders and refused where they are built. Failures are one class, `AmqpException`, to
branch on by `kind()` (`"LinkStolen"`, `"Timeout"`, ...) or `code()`, with the peer's condition
in `condition()`.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/amqp-jvm/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/jvm/weida-amqp-jvm`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
