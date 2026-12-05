# weida-native-full

`libweida_full`: weida and every protocol library (mqtt, amqp, nats, nng, zmq, http) in one
native library, with no Python code but `library_path()`.

You do not install this directly. `pip install "weida[mqtt]"` (or any other extra, or
`weida[full]`) adds it, and `weida` and the protocol packages then open this one library instead
of their own bundled copies, when it is at exactly their version. A copy at another version is
ignored.

```python
import weida_native_full
weida_native_full.library_path()   # absolute path of libweida_full
weida_native_full.__version__      # PEP 440
weida_native_full.CARGO_VERSION    # the workspace version the library reports
```

Build: `uv build --wheel crates/py/weida-native-full` (needs cargo; the build hook builds
`-p weida-full-c`). The wheel is `py3-none-<platform>`.
