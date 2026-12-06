# weida-zmq-jvm

ZeroMQ (ZMTP 3.1) for the JVM and Android, with no libzmq: one JNI library over `libweida_zmq`, the
C ABI of the Rust [weida](https://weida.doodleshnookie.net/) ZeroMQ library, with a Java API on
top. It has all eleven socket types (REQ, REP, DEALER, ROUTER, PUB, SUB, XPUB, XSUB, PUSH, PULL,
PAIR) over `tcp://`, `ipc://` and `inproc://`, multipart messages, PLAIN and CURVE with ZAP
handlers written in Java, the socket monitor, `proxy` and `proxy_steerable`, and libzmq's option
table by libzmq's own names, each option honoured or refused where it is set. It interoperates
with libzmq.

## Install

```kotlin
// Gradle, the JVM
implementation("net.doodleshnookie:weida-zmq-jvm:<version>")
// Gradle, Android (API 24 and up)
implementation("net.doodleshnookie:weida-zmq-jvm-android:<version>")
```

The jar carries its native libraries for Linux x64 and Linux arm64 (Java 17 and up) and extracts
them to a cache directory at first use; the AAR carries them for arm64-v8a, armeabi-v7a, x86_64
and x86. Neither needs a Rust toolchain or a compiler. With `weida-native-full` at the same
version on the class path, this package and `weida-jvm` share one native library.

## Example

```java
import net.doodleshnookie.weida.zmq.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;

try (Context context = new Context();
        RepSocket server = new RepSocket(context);
        ReqSocket client = new ReqSocket(context)) {
    client.connect(server.bind("tcp://127.0.0.1:0", 10, SECONDS), 10, SECONDS);

    client.send(Multipart.of("Hello".getBytes(UTF_8)), 10, SECONDS);
    Multipart request = server.recv(10, SECONDS);
    Sent sent = server.send(Multipart.of("World".getBytes(UTF_8)), 10, SECONDS);
    // sent.queued(): REP and ROUTER say whether a reply was queued or dropped

    Multipart reply = client.recv(10, SECONDS);
    System.out.println(new String(reply.frame(0), UTF_8));
}
```

Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture` (cancelling it
cancels the operation; a send that has not left is withdrawn) and `x(.., timeout, unit)` blocks
for it. A socket's own `ZMQ_SNDTIMEO` and `ZMQ_RCVTIMEO` stay options. A receive waiting on a
socket never holds up a send on it, and `close()` from another thread ends a waiting call with
kind `"ENOTSOCK"`. Failures are one class, `ZmqException`, to branch on by `kind()`, libzmq's
errno name (`"EAGAIN"`, `"EFSM"`, `"EHOSTUNREACH"`, ...).

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/zmq-jvm/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/jvm/weida-zmq-jvm`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
