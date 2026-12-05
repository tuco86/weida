# weida-native-full

`libweida_full`: [weida](https://weida.doodleshnookie.net/) and every protocol library (mqtt,
amqp, nats, nng, zmq, http) in one native library, with no JavaScript but the path to it.

You do not use this package directly. Installed beside `weida` and the protocol packages
(`weida-mqtt`, `weida-amqp`, ...), at exactly their version, it makes all of them open this one
library instead of their own bundled copies, so they run in one process over one library. A copy
at another version is ignored.

```sh
npm install weida weida-mqtt weida-native-full
```

```js
import { libraryPath, version } from "weida-native-full";
libraryPath(); // absolute path of libweida_full for this platform
version;       // the version the library reports
```

The package carries `libweida_full` for Linux x64 and arm64 (glibc), macOS on Apple silicon and
Windows x64, so installing it needs no Rust toolchain and no compiler.

## License

MIT OR Apache-2.0, at your option.
