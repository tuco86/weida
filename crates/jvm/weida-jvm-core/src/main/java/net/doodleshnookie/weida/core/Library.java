package net.doodleshnookie.weida.core;

/**
 * One package's native side: its JNI library and the C library that opens
 * at run time (crates/jvm/shared/README.md, "The loader rule"). A package has
 * exactly one subclass, its {@code Native} class, created once through
 * {@link #open}. The abstract methods other than {@link #error},
 * {@link #systemLoad} and {@link #systemLoadLibrary} are {@code native}
 * there: the shared JNI sources (crates/jvm/shared/src) implement them for
 * every package, over the package's C library.
 *
 * <p>Not API: public only for the weida packages built on this core.
 */
public abstract class Library {
    private final String name;
    private final String stem;
    private volatile String path;
    private Waiter waiter;

    /**
     * {@code name} names the package's threads ({@code <name>-waiter}), e.g.
     * {@code weida} or {@code weida-mqtt}; {@code stem} is cargo's lib name of
     * its C library, e.g. {@code weida} or {@code weida_mqtt}.
     */
    protected Library(String name, String stem) {
        this.name = name;
        this.stem = stem;
    }

    /**
     * Loads the package's JNI library and opens its C library by the loader
     * rule; returns {@code library}. Call it once, from the static
     * initializer of the package's {@code Native} class.
     *
     * @throws UnsatisfiedLinkError when a library does not load, or the C
     *     library reports another version than the JNI library was built for
     *     (naming both)
     */
    protected static <L extends Library> L open(L library) {
        Library opened = library;
        opened.path = Loader.open(opened);
        return library;
    }

    /** The package's name, e.g. {@code weida}. */
    public final String name() {
        return name;
    }

    /** Cargo's lib name of the C library, e.g. {@code weida}. */
    public final String stem() {
        return stem;
    }

    /**
     * The C library this package opened: the path of {@code libweida_full} of
     * weida-native-full, or of the package's own library (on Android its file
     * name).
     */
    public final String libraryPath() {
        return path;
    }

    /** The waiter thread of this library, started with the first registration. */
    final Waiter waiter() {
        synchronized (this) {
            if (waiter == null) {
                waiter = new Waiter(this);
            }
            return waiter;
        }
    }

    // ---- native: crates/jvm/shared/src ----

    /** The version the JNI library was built for: the package's own. */
    protected abstract String expectedVersion();

    /**
     * Opens the C library at {@code path} (or by its file name) through the
     * loader stub, which refuses one that reports another version than
     * {@link #expectedVersion()}, naming both.
     *
     * @throws UnsatisfiedLinkError with the stub's reason
     */
    protected abstract void load(String path);

    /** Releases a handle of {@code kind} (the package's generated {@code Kind}). */
    protected abstract void drop(int kind, long handle);

    /** The readiness descriptor of a handle of {@code kind} (R11); throws the package's exception. */
    protected abstract long fd(int kind, long handle);

    /** A non-blocking, close-on-exec pipe: {read end, write end}. */
    protected abstract long[] wakeCreate();

    /** Writes one byte to the wake pipe's write end. */
    protected abstract void wake(long fd);

    /** Reads the wake pipe's read end empty. */
    protected abstract void drain(long fd);

    /**
     * The library's poll over {@code fds[0, n)} for up to {@code timeoutMs}
     * (below 0 forever): the number of ready descriptors, each marked in
     * {@code ready}; -1 on EINTR.
     */
    protected abstract int poll(long[] fds, int n, long timeoutMs, boolean[] ready);

    // ---- the package's own ----

    /** The package's exception of an ABI code ({@link NativeException#EAGAIN}, ...), without a record. */
    protected abstract RuntimeException error(int code);

    /**
     * {@code System.load(path)}, called here so that the JNI library binds to
     * the class loader of the package's {@code Native} class (the caller of
     * {@code System.load} decides).
     */
    protected abstract void systemLoad(String path);

    /** {@code System.loadLibrary(name)}, for the same reason as {@link #systemLoad}. */
    protected abstract void systemLoadLibrary(String name);
}
