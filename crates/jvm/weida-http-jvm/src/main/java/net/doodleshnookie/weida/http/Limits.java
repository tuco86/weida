package net.doodleshnookie.weida.http;

import java.util.OptionalLong;

/**
 * What this side accepts from its peer, immutable: bounds that hold back a
 * peer that sends too much. Every bound is the recipient's own; there is no
 * way to switch one off. An unset bound is the library's default
 * ({@link Http#DEFAULT_MAX_HEAD_BYTES} and its siblings).
 * {@code maxHeadBytes}: the largest head, field section or trailer section,
 * in bytes. {@code maxFields}: fields in one section. {@code maxChunkLine}:
 * the largest HTTP/1.1 chunk-size line. {@code maxFrameSize}: the largest
 * HTTP/2 frame payload, 16 384 to 16 777 215, checked where the options that
 * carry the limits are built.
 */
public final class Limits {
    private final long maxHeadBytes;
    private final long maxFields;
    private final long maxChunkLine;
    private final long maxFrameSize;

    private Limits(Builder b) {
        this.maxHeadBytes = b.maxHeadBytes;
        this.maxFields = b.maxFields;
        this.maxChunkLine = b.maxChunkLine;
        this.maxFrameSize = b.maxFrameSize;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Empty where unset: the library's default. */
    public OptionalLong maxHeadBytes() {
        return Values.optional(maxHeadBytes);
    }

    public OptionalLong maxFields() {
        return Values.optional(maxFields);
    }

    public OptionalLong maxChunkLine() {
        return Values.optional(maxChunkLine);
    }

    public OptionalLong maxFrameSize() {
        return Values.optional(maxFrameSize);
    }

    /** The C limits, for one options build; the caller releases them with {@link Kind#LIMITS}. */
    long build() {
        return Native.limitsNew(new long[] {maxHeadBytes, maxFields, maxChunkLine, maxFrameSize});
    }

    /** The C limits of {@code limits}, 0 for {@code null}. */
    static long build(Limits limits) {
        return limits == null ? 0 : limits.build();
    }

    @Override
    public String toString() {
        return "Limits(maxHeadBytes=" + maxHeadBytes() + ", maxFields=" + maxFields() + ", maxChunkLine="
                + maxChunkLine() + ", maxFrameSize=" + maxFrameSize() + ")";
    }

    /** The bounds of a {@link Limits}, each unset (the library's default) until given. */
    public static final class Builder {
        private long maxHeadBytes = -1;
        private long maxFields = -1;
        private long maxChunkLine = -1;
        private long maxFrameSize = -1;

        Builder() {}

        public Builder maxHeadBytes(long bytes) {
            this.maxHeadBytes = Values.bounded("maxHeadBytes", bytes, Long.MAX_VALUE);
            return this;
        }

        public Builder maxFields(long fields) {
            this.maxFields = Values.bounded("maxFields", fields, Long.MAX_VALUE);
            return this;
        }

        public Builder maxChunkLine(long bytes) {
            this.maxChunkLine = Values.bounded("maxChunkLine", bytes, Long.MAX_VALUE);
            return this;
        }

        /** 16 384 to 16 777 215 for options that work; anything a 32-bit unsigned value holds is taken here. */
        public Builder maxFrameSize(long bytes) {
            this.maxFrameSize = Values.bounded("maxFrameSize", bytes, Values.U32);
            return this;
        }

        public Limits build() {
            return new Limits(this);
        }
    }
}
