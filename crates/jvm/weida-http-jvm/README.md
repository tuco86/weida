# weida-http-jvm

HTTP/1.1, HTTP/2 and HTTP/3 for the JVM and Android, a client and a server: one JNI library over
`libweida_http`, the C ABI of the Rust [weida](https://weida.doodleshnookie.net/) HTTP library,
with a Java API on top. The client pools connections, speaks HTTP/2 over TLS by ALPN and HTTP/3
over QUIC, streams request and response bodies, and refuses a body past the caller's cap. The
server binds TCP, TLS and QUIC listeners and hands out one exchange per request, pulled and
answered once.

## Install

```kotlin
// Gradle, the JVM
implementation("net.doodleshnookie:weida-http-jvm:<version>")
// Gradle, Android (API 24 and up)
implementation("net.doodleshnookie:weida-http-jvm-android:<version>")
```

The jar carries its native libraries for Linux x64 and Linux arm64 (Java 17 and up) and extracts
them to a cache directory at first use; the AAR carries them for arm64-v8a, armeabi-v7a, x86_64
and x86. Neither needs a Rust toolchain or a compiler. With `weida-native-full` at the same
version on the class path, this package and `weida-jvm` share one native library.

## Example

```java
import net.doodleshnookie.weida.http.*;
import static java.util.concurrent.TimeUnit.SECONDS;

try (Server server = new Server(); Client client = new Client()) {
    Address where = server.bindTcp("127.0.0.1:0", 10, SECONDS);
    new Thread(() -> {
        for (Exchange exchange : server) {          // ends once the server shuts down
            try (exchange) {
                exchange.respond(200, Fields.of("content-type", "text/plain"),
                        ("you asked for " + exchange.path()).getBytes(), 10, SECONDS);
            } catch (InterruptedException e) {
                return;
            }
        }
    }).start();

    try (Response response = client.request("GET", "http://127.0.0.1:" + where.port() + "/hello",
            10, SECONDS)) {
        System.out.println(response.status() + " " + new String(response.read(1 << 20, 10, SECONDS)));
    }
    server.shutdown(10, SECONDS);
}
```

Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture` (cancelling it
cancels the operation) and `x(.., timeout, unit)` blocks for it. A body is read under a cap
(`read(max, ..)`, or `readAll` for the largest Java array), chunk by chunk (`recv`, iteration),
or as an `InputStream`. Values are built with builders and refused where they are built.
Failures are one class, `HttpException`, to branch on by `kind()` (`"TooLarge"`, `"Timeout"`,
...) or `code()`.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/http-jvm/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/jvm/weida-http-jvm`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
