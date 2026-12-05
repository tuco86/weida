package net.doodleshnookie.weida.nng;

import java.util.OptionalLong;

/**
 * What one dialler or listener is configured with beyond its socket's
 * options, passed to {@link NngSocket#dialAsync(String, EndpointOptions)}
 * and {@link NngSocket#listenAsync(String, EndpointOptions)}: the receive
 * limit of that endpoint, the one option NNG allows per endpoint ("set before
 * endpoint creation, ideally per listener"). Immutable.
 */
public final class EndpointOptions {
    private final long recvMaxSize;

    private EndpointOptions(long recvMaxSize) {
        this.recvMaxSize = recvMaxSize;
    }

    /** Options with nothing set: the socket's own limit. */
    public static Builder builder() {
        return new Builder();
    }

    /** The receive limit of this endpoint in bytes (0 is unlimited); empty for the socket's. */
    public OptionalLong recvMaxSize() {
        return Values.optional(recvMaxSize);
    }

    /** The C options for the call that needs them; the caller drops them through {@link Kind#ENDPOINT_OPTIONS}. */
    long build() {
        return Native.endpointOptionsNew(recvMaxSize);
    }

    @Override
    public String toString() {
        return "EndpointOptions(recvMaxSize=" + (recvMaxSize < 0 ? "the socket's" : String.valueOf(recvMaxSize)) + ")";
    }

    /** The builder of {@link EndpointOptions}. */
    public static final class Builder {
        private long recvMaxSize = -1;

        private Builder() {}

        /** The largest message this endpoint accepts, in bytes; 0 is unlimited. */
        public Builder recvMaxSize(long bytes) {
            this.recvMaxSize = Values.count("recvMaxSize", bytes);
            return this;
        }

        public EndpointOptions build() {
            return new EndpointOptions(recvMaxSize);
        }
    }
}
