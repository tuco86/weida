# weida-mqtt-jvm

An MQTT 5.0 client for the JVM and Android: one JNI library over `libweida_mqtt`, the C ABI of
the Rust [weida](https://weida.doodleshnookie.net/) MQTT client, with a Java API on top. It
connects over TCP or TLS, publishes at QoS 0, 1 and 2 with a completion that says what the hop
certified, subscribes with all four subscription options and Subscription Identifiers, keeps a
session across reconnects, answers enhanced authentication (AUTH) rounds, and reports every MQTT
reason code by name.

## Install

```kotlin
// Gradle, the JVM
implementation("net.doodleshnookie:weida-mqtt-jvm:<version>")
// Gradle, Android (API 24 and up)
implementation("net.doodleshnookie:weida-mqtt-jvm-android:<version>")
```

The jar carries its native libraries for Linux x64 and Linux arm64 (Java 17 and up) and extracts
them to a cache directory at first use; the AAR carries them for arm64-v8a, armeabi-v7a, x86_64
and x86. Neither needs a Rust toolchain or a compiler. With `weida-native-full` at the same
version on the class path, this package and `weida-jvm` share one native library.

## Example

```java
import net.doodleshnookie.weida.mqtt.*;
import java.util.List;
import static java.util.concurrent.TimeUnit.SECONDS;

try (Context context = new Context();
        Connection connection = context.connect("127.0.0.1:1883",
                ConnectOptions.builder("sensor-1").build(), 10, SECONDS)) {
    Client client = connection.client();
    List<Integer> granted = client.subscribe(List.of(new Subscription("room/+", 2)), 10, SECONDS);
    // granted: one code per filter, [2]

    Completion done = client.publish(
            Message.builder("room/12", "21.5".getBytes()).qos(2).build(), 10, SECONDS);
    // done.kind() == Completion.Kind.COMPLETE: the PUBCOMP arrived

    for (Delivery delivery : connection.events()) {
        System.out.println(delivery.topic() + " " + new String(delivery.payload()));
        break;
    }
    client.disconnect(10, SECONDS);
}
```

Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture` (cancelling it
cancels the operation) and `x(.., timeout, unit)` blocks for it. Values are built with builders
and refused where they are built. Failures are one class, `MqttException`, to branch on by
`kind()` (`"NotAuthorized"`, `"Timeout"`, ...) or `code()`, with the reason code byte in
`reasonCode()`.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/mqtt-jvm/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/jvm/weida-mqtt-jvm`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
