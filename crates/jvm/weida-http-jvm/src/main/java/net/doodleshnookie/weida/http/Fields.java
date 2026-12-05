package net.doodleshnookie.weida.http;

import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * The fields of an HTTP message, in order, names case-insensitive: the
 * {@code weida-http} {@code Fields}, with the lookups of the Python package
 * ({@code get}, {@code getAll}). Unlike {@code java.net.http.HttpHeaders},
 * which is a map of names to value lists, it keeps every field as it came,
 * in order, a repeated name as many fields, and can mark a credential.
 *
 * <p>{@code new Fields()} is empty; {@link #of(String...)} and
 * {@link #Fields(Map)} fill it from pairs or a map. Names are kept
 * lowercased. A value is a {@link String} of ISO-8859-1 characters (what RFC
 * 9110 section 5.5 says a value's characters are; one past U+00FF is an
 * {@link IllegalArgumentException}) or bytes, copied; reading gives a
 * {@link String}, {@link #raw()} the octets. {@link #add} and {@link #set}
 * refuse, at the line that wrote them, what the wire cannot carry: the
 * library judges each field (kind {@code "EncodeError"}).
 * {@link #addSensitive} marks a credential: it is never indexed by HTTP/2 or
 * HTTP/3 header compression and prints as {@code <redacted>}.
 *
 * <p>A {@link Fields} is not safe to change from two threads at once; a
 * request copies it when it starts, so it may be changed afterwards.
 */
public final class Fields implements Iterable<Map.Entry<String, String>> {
    private static final class Entry {
        final String name;
        final byte[] value;
        final boolean sensitive;

        Entry(String name, byte[] value, boolean sensitive) {
            this.name = name;
            this.value = value;
            this.sensitive = sensitive;
        }
    }

    private List<Entry> entries = new ArrayList<Entry>();

    /** No fields. */
    public Fields() {}

    /** An independent copy of {@code other}. */
    public Fields(Fields other) {
        entries.addAll(Objects.requireNonNull(other, "other").entries);
    }

    /** The fields of {@code map}, in its iteration order. */
    public Fields(Map<String, String> map) {
        for (Map.Entry<String, String> field : Objects.requireNonNull(map, "map").entrySet()) {
            add(field.getKey(), field.getValue());
        }
    }

    /** The fields {@code name, value, name, value, ...}, in order; a name may repeat. */
    public static Fields of(String... namesAndValues) {
        Objects.requireNonNull(namesAndValues, "namesAndValues");
        if (namesAndValues.length % 2 != 0) {
            throw new IllegalArgumentException("fields are name, value pairs: " + namesAndValues.length + " strings");
        }
        Fields fields = new Fields();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            fields.add(namesAndValues[i], namesAndValues[i + 1]);
        }
        return fields;
    }

    /** The fields of a received message, already judged by the peer's decoder and the library: name, value pairs. */
    static Fields received(Object[] pairs) {
        Fields fields = new Fields();
        for (int i = 0; i + 1 < pairs.length; i += 2) {
            fields.entries.add(new Entry((String) pairs[i], (byte[]) pairs[i + 1], false));
        }
        return fields;
    }

    /** Adds a field after the others; returns this. */
    public Fields add(String name, String value) {
        return put(name, octets(value), false, false);
    }

    /** Adds a field of {@code value}'s bytes (copied) after the others; returns this. */
    public Fields add(String name, byte[] value) {
        return put(name, copy(value), false, false);
    }

    /** Adds a credential: never indexed by header compression, never printed; returns this. */
    public Fields addSensitive(String name, String value) {
        return put(name, octets(value), true, false);
    }

    /** {@link #addSensitive(String, String)} of {@code value}'s bytes (copied). */
    public Fields addSensitive(String name, byte[] value) {
        return put(name, copy(value), true, false);
    }

    /** Replaces every field named {@code name} with one holding {@code value}; returns this. */
    public Fields set(String name, String value) {
        return put(name, octets(value), false, true);
    }

    /** {@link #set(String, String)} of {@code value}'s bytes (copied). */
    public Fields set(String name, byte[] value) {
        return put(name, copy(value), false, true);
    }

    private Fields put(String name, byte[] value, boolean sensitive, boolean replace) {
        Native.fieldsCheck(Values.text("name", name), value);
        String key = name.toLowerCase(Locale.ROOT);
        if (replace) {
            remove(key);
        }
        entries.add(new Entry(key, value, sensitive));
        return this;
    }

    /** Removes every field named {@code name}; whether there was one. */
    public boolean remove(String name) {
        String key = key(name);
        List<Entry> kept = new ArrayList<Entry>(entries.size());
        for (Entry entry : entries) {
            if (!entry.name.equals(key)) {
                kept.add(entry);
            }
        }
        boolean removed = kept.size() != entries.size();
        entries = kept;
        return removed;
    }

    /** The first value of {@code name}, or {@code null}. */
    public String get(String name) {
        return get(name, null);
    }

    /** The first value of {@code name}, or {@code fallback}. */
    public String get(String name, String fallback) {
        String key = key(name);
        for (Entry entry : entries) {
            if (entry.name.equals(key)) {
                return latin1(entry.value);
            }
        }
        return fallback;
    }

    /** Every value of {@code name}, in order. */
    public List<String> getAll(String name) {
        String key = key(name);
        List<String> values = new ArrayList<String>();
        for (Entry entry : entries) {
            if (entry.name.equals(key)) {
                values.add(latin1(entry.value));
            }
        }
        return Collections.unmodifiableList(values);
    }

    /** Whether a field named {@code name} is there. */
    public boolean contains(String name) {
        return get(name) != null;
    }

    /** The number of fields, repeats counted. */
    public int size() {
        return entries.size();
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }

    /** Every field as name and octets, in order, the octets a copy. */
    public List<Map.Entry<String, byte[]>> raw() {
        List<Map.Entry<String, byte[]>> out = new ArrayList<Map.Entry<String, byte[]>>(entries.size());
        for (Entry entry : entries) {
            out.add(new AbstractMap.SimpleImmutableEntry<String, byte[]>(entry.name, entry.value.clone()));
        }
        return Collections.unmodifiableList(out);
    }

    /** An independent copy. */
    public Fields copy() {
        return new Fields(this);
    }

    /** Name and value per field, in order, the value as a string. */
    @Override
    public Iterator<Map.Entry<String, String>> iterator() {
        List<Map.Entry<String, String>> out = new ArrayList<Map.Entry<String, String>>(entries.size());
        for (Entry entry : entries) {
            out.add(new AbstractMap.SimpleImmutableEntry<String, String>(entry.name, latin1(entry.value)));
        }
        return Collections.unmodifiableList(out).iterator();
    }

    /** Whether {@code other} holds the same fields in the same order: names and octets, not whether one is sensitive. */
    @Override
    public boolean equals(Object other) {
        if (!(other instanceof Fields)) {
            return false;
        }
        List<Entry> theirs = ((Fields) other).entries;
        if (theirs.size() != entries.size()) {
            return false;
        }
        for (int i = 0; i < entries.size(); i++) {
            Entry a = entries.get(i);
            Entry b = theirs.get(i);
            if (!a.name.equals(b.name) || !Arrays.equals(a.value, b.value)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int hashCode() {
        int hash = 1;
        for (Entry entry : entries) {
            hash = 31 * hash + entry.name.hashCode();
            hash = 31 * hash + Arrays.hashCode(entry.value);
        }
        return hash;
    }

    /** The fields as text, a sensitive value as {@code <redacted>}. */
    @Override
    public String toString() {
        StringBuilder out = new StringBuilder("Fields[");
        for (int i = 0; i < entries.size(); i++) {
            Entry entry = entries.get(i);
            out.append(i == 0 ? "" : ", ").append(entry.name).append(": ")
                    .append(entry.sensitive ? "<redacted>" : latin1(entry.value));
        }
        return out.append(']').toString();
    }

    /** The C list of these fields for one call; the caller releases it with {@link Kind#FIELDS}. */
    long build() {
        int n = entries.size();
        String[] names = new String[n];
        byte[][] values = new byte[n][];
        boolean[] sensitive = new boolean[n];
        for (int i = 0; i < n; i++) {
            Entry entry = entries.get(i);
            names[i] = entry.name;
            values[i] = entry.value;
            sensitive[i] = entry.sensitive;
        }
        return Native.fieldsBuild(names, values, sensitive);
    }

    /** The C list of {@code fields}, 0 for {@code null}. */
    static long build(Fields fields) {
        return fields == null ? 0 : fields.build();
    }

    private static String key(String name) {
        return Values.text("name", name).toLowerCase(Locale.ROOT);
    }

    private static byte[] copy(byte[] value) {
        return Objects.requireNonNull(value, "value").clone();
    }

    /** A value's characters as ISO-8859-1 octets. */
    private static byte[] octets(String value) {
        Objects.requireNonNull(value, "value");
        byte[] out = new byte[value.length()];
        for (int i = 0; i < out.length; i++) {
            char c = value.charAt(i);
            if (c > 0xFF) {
                throw new IllegalArgumentException(
                        "a field value holds characters outside ISO-8859-1; pass bytes");
            }
            out[i] = (byte) c;
        }
        return out;
    }

    private static String latin1(byte[] octets) {
        return new String(octets, StandardCharsets.ISO_8859_1);
    }
}
