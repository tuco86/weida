# weida-nats-jvm

A Core NATS client for the JVM and Android: one JNI library over `libweida_nats`, the C ABI of the
Rust [weida](https://weida.doodleshnookie.net/) NATS client, with a Java API on top. It connects
over TCP or TLS, publishes with optional headers and reply subjects, subscribes with wildcards and
queue groups, makes requests with a mandatory window (a reply, `NoResponders` or `RequestTimeout`,
three facts kept apart), collects scatter-gather replies, signs the server's nonce through your own
signer, and reports what the server refused after the call returned.

## Install

```kotlin
// Gradle, the JVM
implementation("net.doodleshnookie:weida-nats-jvm:<version>")
// Gradle, Android (API 24 and up)
implementation("net.doodleshnookie:weida-nats-jvm-android:<version>")
```

The jar carries its native libraries for Linux x64 and Linux arm64 (Java 17 and up) and extracts
them to a cache directory at first use; the AAR carries them for arm64-v8a, armeabi-v7a, x86_64
and x86. Neither needs a Rust toolchain or a compiler. With `weida-native-full` at the same
version on the class path, this package and `weida-jvm` share one native library.

## Example

```java
import net.doodleshnookie.weida.nats.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;

try (Connection nats = Nats.connect("127.0.0.1", Nats.DEFAULT_PORT, null, 10, SECONDS)) {
    Subscription orders = nats.subscribe("orders.>", 10, SECONDS);
    nats.publish("orders.created", "{}".getBytes(UTF_8), 10, SECONDS);
    Message message = orders.next(10, SECONDS);
    // message.subjectStr() is "orders.created"

    try {
        // The window is mandatory: a request API that can hang is a bug.
        Message reply = nats.request("service.echo", "ping".getBytes(UTF_8), 2, SECONDS);
    } catch (NatsException e) {
        // e.kind() is "NoResponders" (nobody was listening, now) or
        // "RequestTimeout" (somebody may well have been)
    }
    nats.close(10, SECONDS);
}
```

Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture` (cancelling it
cancels the operation) and `x(.., timeout, unit)` blocks for it. Options are built with
`ConnectOptions.builder()` and refused where they are built. Failures are one class,
`NatsException`, to branch on by `kind()` or `code()`.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/nats-jvm/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/jvm/weida-nats-jvm`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
