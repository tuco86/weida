# weida-nng-jvm

The nanomsg Scalability Protocols (NNG) for the JVM and Android: one JNI library over
`libweida_nng`, the C ABI of the Rust [weida](https://weida.doodleshnookie.net/) SP
implementation, with a Java API on top. The eleven protocols (REQ/REP, PUSH/PULL, PUB/SUB,
PAIR v0 and v1, SURVEYOR/RESPONDENT, BUS) as one class each, contexts for parallel transactions,
raw sockets and `device`, over `tcp://`, `tls+tcp://`, `ipc://` and `inproc://`, with the pipes a
socket is connected to (IPC peer credentials, what TLS verified) and a pipe-event stream that
admits or refuses a connection before it becomes a pipe. It speaks NNG's wire protocol, so its
sockets talk to the NNG C library and to pynng.

## Install

```kotlin
// Gradle, the JVM
implementation("net.doodleshnookie:weida-nng-jvm:<version>")
// Gradle, Android (API 24 and up)
implementation("net.doodleshnookie:weida-nng-jvm-android:<version>")
```

The jar carries its native libraries for Linux x64 and Linux arm64 (Java 17 and up) and extracts
them to a cache directory at first use; the AAR carries them for arm64-v8a, armeabi-v7a, x86_64
and x86. Neither needs a Rust toolchain or a compiler. With `weida-native-full` at the same
version on the class path, this package and `weida-jvm` share one native library.

## Example

```java
import net.doodleshnookie.weida.nng.*;
import static java.util.concurrent.TimeUnit.SECONDS;

try (Context context = new Context();
        RepSocket server = new RepSocket(context);
        ReqSocket client = new ReqSocket(context)) {
    String url = server.listen("tcp://127.0.0.1:0", 10, SECONDS); // the port it got
    client.dial(url, 10, SECONDS);

    client.send("Hello".getBytes(), 10, SECONDS);
    byte[] request = server.recv(10, SECONDS);
    server.send("World".getBytes(), 10, SECONDS);
    byte[] reply = client.recv(10, SECONDS);
}
```

Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture` (cancelling it
cancels the operation, and a cancelled receive loses nothing) and `x(.., timeout, unit)` blocks for
it. Options are built with builders (`SocketOptions`, `EndpointOptions`, `Tls`) and refused where
they are built. Failures are one class, `NngException`, to branch on by `kind()` (NNG's errno:
`"ESTATE"`, `"ETIMEDOUT"`, `"EPEERAUTH"`, ...) or `code()`.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/nng-jvm/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/jvm/weida-nng-jvm`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
