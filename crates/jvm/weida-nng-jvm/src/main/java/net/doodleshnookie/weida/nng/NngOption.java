package net.doodleshnookie.weida.nng;

/**
 * One row of {@code nng_options(5)}, as this library answers it: the
 * {@link #name()} NNG uses (what a ported program greps for), the
 * {@link #scope()}, whether it is {@link #honoured()}, a {@link #note()}
 * (what honours it, or what is missing), {@link #honouredBy()} (the Rust item
 * that carries it, {@code null} when refused) and the {@link #refusal()}:
 * why it is refused, {@code null} when it is honoured. Read from the library
 * once, in {@link Nng#OPTIONS}; immutable.
 */
public final class NngOption {
    private final String name;
    private final String scope;
    private final boolean honoured;
    private final String note;
    private final String refusal;
    private final String honouredBy;

    private NngOption(String name, String scope, boolean honoured, String note, String refusal, String honouredBy) {
        this.name = name;
        this.scope = scope;
        this.honoured = honoured;
        this.note = note;
        this.refusal = refusal;
        this.honouredBy = honouredBy;
    }

    /** Row {@code index} of the library's table. */
    static NngOption row(long index) {
        boolean honoured = Native.optionIsHonoured(index);
        String refusal = null;
        if (!honoured) {
            try {
                Native.optionCheck(index);
            } catch (NngException refused) {
                refusal = refused.getMessage();
            }
        }
        return new NngOption(Native.optionName(index), scope(Native.optionScope(index)), honoured,
                Native.optionNote(index), refusal, Native.optionHonouredBy(index));
    }

    private static String scope(int scope) {
        String[] names = {"socket", "dialer", "listener", "pipe", "transport"};
        for (String name : names) {
            if (Nng.constant("WEIDA_NNG_SCOPE_" + name.toUpperCase(java.util.Locale.ROOT)) == scope) {
                return name;
            }
        }
        throw new IllegalStateException("libweida_nng has an option scope " + scope + " this package does not name");
    }

    /** NNG's name, {@code NNG_OPT_RECVMAXSZ}. */
    public String name() {
        return name;
    }

    /** {@code "socket"}, {@code "dialer"}, {@code "listener"}, {@code "pipe"} or {@code "transport"}. */
    public String scope() {
        return scope;
    }

    /** Whether this library honours the option. */
    public boolean honoured() {
        return honoured;
    }

    /** What honours it, or what is missing. */
    public String note() {
        return note;
    }

    /** Why the option is refused, with its name; {@code null} when it is honoured. */
    public String refusal() {
        return refusal;
    }

    /** The Rust item that carries the option; {@code null} when it is refused. */
    public String honouredBy() {
        return honouredBy;
    }

    @Override
    public String toString() {
        return "NngOption(" + name + ", " + (honoured ? "honoured" : "refused") + ")";
    }
}
