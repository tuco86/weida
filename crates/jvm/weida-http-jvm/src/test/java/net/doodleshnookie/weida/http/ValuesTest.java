package net.doodleshnookie.weida.http;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The value classes: fields, methods, statuses, versions, URLs, addresses.
 * The Python package's tests/unit/test_values.py.
 */
class ValuesTest {
    static List<String> names(Fields fields) {
        List<String> names = new ArrayList<>();
        for (Map.Entry<String, String> field : fields) {
            names.add(field.getKey());
        }
        return names;
    }

    // ---- Fields ----

    @Test
    void namesAreCaseInsensitiveAndKeptLowercased() {
        Fields fields = new Fields().add("Content-Type", "text/plain");
        assertEquals("text/plain", fields.get("CONTENT-type"));
        assertTrue(fields.contains("content-TYPE"));
        assertEquals(List.of("content-type"), names(fields));
    }

    @Test
    void aNameMayRepeatAndOrderIsKept() {
        Fields fields = Fields.of("set-cookie", "a=1", "accept", "*/*", "Set-Cookie", "b=2");
        assertEquals("a=1", fields.get("set-cookie"), "get is the first value");
        assertEquals(List.of("a=1", "b=2"), fields.getAll("SET-COOKIE"));
        assertEquals(List.of("set-cookie", "accept", "set-cookie"), names(fields));
        assertEquals(3, fields.size());
    }

    @Test
    void aMissingName() {
        Fields fields = Fields.of("a", "1");
        assertNull(fields.get("b"));
        assertEquals("x", fields.get("b", "x"));
        assertEquals(List.of(), fields.getAll("b"));
        assertFalse(fields.contains("b"));
    }

    @Test
    void setReplacesEveryValueOfTheName() {
        Fields fields = Fields.of("a", "1", "b", "x", "A", "2");
        fields.set("a", "3");
        assertEquals(List.of("3"), fields.getAll("a"));
        assertEquals("x", fields.get("b"));
    }

    @Test
    void removeSaysWhetherThereWasOne() {
        Fields fields = Fields.of("a", "1");
        assertTrue(fields.remove("A"));
        assertFalse(fields.remove("a"));
        assertEquals(0, fields.size());
        assertTrue(fields.isEmpty());
    }

    @Test
    void aMapPairsAndFieldsConvert() {
        Map<String, String> map = new LinkedHashMap<>();
        map.put("a", "1");
        map.put("B", "2");
        Fields fromMap = new Fields(map);
        assertEquals(List.of("a", "b"), names(fromMap));
        assertArrayEquals(new byte[] {'1'}, fromMap.raw().get(0).getValue());
        Fields original = Fields.of("a", "1");
        Fields copy = new Fields(original);
        copy.add("b", "2");
        assertEquals(1, original.size(), "a copy is independent");
        assertEquals(Fields.of("a", "1"), original);
        assertEquals(original, original.copy());
        assertThrows(IllegalArgumentException.class, () -> Fields.of("a"));
    }

    @Test
    void valuesAreOctetsReadAsIso88591() {
        Fields fields = new Fields().add("x", "caf\u00e9");
        assertArrayEquals(new byte[] {'c', 'a', 'f', (byte) 0xe9}, fields.raw().get(0).getValue());
        assertEquals("caf\u00e9", fields.get("x"));
        fields.add("y", new byte[] {(byte) 0xff, (byte) 0xfe});
        assertEquals("\u00ff\u00fe", fields.get("y"));
        assertThrows(IllegalArgumentException.class, () -> fields.add("z", "\u2603"));
    }

    @Test
    void theBytesOfAValueAreKeptAsTheyWereAdded() {
        byte[] value = {'a'};
        Fields fields = new Fields().add("a", value);
        value[0] = 'b';
        assertEquals("a", fields.get("a"));
        fields.raw().get(0).getValue()[0] = 'c';
        assertEquals("a", fields.get("a"));
    }

    @Test
    void theLibraryJudgesWhatTheWireCannotCarry() {
        Fields fields = new Fields();
        String[][] refused = {{"bad name", "x"}, {"", "x"}, {"a", "line\r\nbreak"}, {"a", " padded "}, {"a", "nul\0"}};
        for (String[] field : refused) {
            HttpException e = assertThrows(HttpException.class, () -> fields.add(field[0], field[1]),
                    field[0] + ": " + field[1]);
            assertEquals("EncodeError", e.kind());
            assertEquals(HttpException.Code.ENCODE, e.code());
        }
        assertEquals(0, fields.size(), "a refused field is not added");
        assertThrows(HttpException.class, () -> fields.set("bad name", "x"));
        assertThrows(HttpException.class, () -> Fields.of("bad name", "x"));
    }

    @Test
    void aMissingValueIsANullPointer() {
        assertThrows(NullPointerException.class, () -> new Fields().add(null, "x"));
        assertThrows(NullPointerException.class, () -> new Fields().add("a", (String) null));
        assertThrows(NullPointerException.class, () -> new Fields().add("a", (byte[]) null));
        assertThrows(NullPointerException.class, () -> new Fields((Map<String, String>) null));
    }

    @Test
    void aSensitiveValueNeverPrints() {
        Fields fields = new Fields().addSensitive("authorization", "Bearer secret").add("accept", "*/*");
        String shown = fields.toString();
        assertFalse(shown.contains("secret"), shown);
        assertTrue(shown.contains("<redacted>"), shown);
        assertTrue(shown.contains("*/*"), shown);
        assertEquals("Bearer secret", fields.get("authorization"), "the value is still there to send");
    }

    @Test
    void fieldsCompareByContent() {
        assertEquals(Fields.of("a", "1"), Fields.of("A", "1"));
        assertEquals(Fields.of("a", "1").hashCode(), Fields.of("A", "1").hashCode());
        assertNotEquals(Fields.of("a", "1"), Fields.of("a", "2"));
        assertNotEquals(Fields.of("a", "1"), Map.of("a", "1"));
    }

    // ---- methods, statuses, versions ----

    @Test
    void theNineMethodsAreStrings() {
        assertEquals(List.of("GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS", "PATCH", "TRACE", "CONNECT"),
                List.of(Method.GET, Method.HEAD, Method.POST, Method.PUT, Method.DELETE, Method.OPTIONS, Method.PATCH,
                        Method.TRACE, Method.CONNECT));
    }

    @Test
    void anyTokenIsAMethod() {
        assertEquals("PROPFIND", Method.check("PROPFIND"));
        assertEquals("get", Method.check("get"), "methods are case-sensitive tokens");
        assertEquals("M-SEARCH", Method.check("M-SEARCH"));
    }

    @Test
    void aNonTokenIsRefusedAsTheLibraryRefusesIt() {
        for (String bad : new String[] {"", "GE T", "GET\r\n", "G(T", "caf\u00e9"}) {
            HttpException e = assertThrows(HttpException.class, () -> Method.check(bad), bad);
            assertEquals("EncodeError", e.kind());
        }
        assertThrows(NullPointerException.class, () -> Method.check(null));
    }

    @Test
    void theSixStatusesAreTheLibrarys() {
        assertEquals(List.of(200, 204, 400, 404, 500, 501), List.of(Status.OK, Status.NO_CONTENT, Status.BAD_REQUEST,
                Status.NOT_FOUND, Status.INTERNAL_SERVER_ERROR, Status.NOT_IMPLEMENTED));
    }

    @Test
    void aStatusIsClassifiedByItsHundreds() {
        Object[][] table = {
            {100, true, false, false}, {199, true, false, false}, {200, false, true, false},
            {299, false, true, false}, {301, false, false, true}, {404, false, false, false},
            {999, false, false, false},
        };
        for (Object[] row : table) {
            int code = (Integer) row[0];
            assertEquals(List.of(row[1], row[2], row[3]),
                    List.of(Status.isInformational(code), Status.isSuccess(code), Status.isRedirection(code)),
                    String.valueOf(code));
        }
    }

    @Test
    void aStatusOutsideThreeDigitsIsRefused() {
        for (int code : new int[] {0, 99, 1000, -1, 65736}) {
            HttpException e = assertThrows(HttpException.class, () -> Status.check(code), String.valueOf(code));
            assertEquals("ProtocolError", e.kind());
            assertThrows(HttpException.class, () -> Status.isSuccess(code), String.valueOf(code));
        }
        assertEquals(204, Status.check(204));
    }

    @Test
    void aVersionIsSpelledAsThePythonPackageSpellsIt() {
        assertEquals("HTTP/1.1", Version.HTTP_1_1.text());
        assertEquals("HTTP/2", Version.HTTP_2.text());
        assertEquals("HTTP/3", Version.HTTP_3.toString());
        assertEquals(Version.HTTP_2, Version.of((int) Http.constant("WEIDA_HTTP_VERSION_HTTP2")));
        assertEquals(Version.HTTP_3, Version.of((int) Http.constant("WEIDA_HTTP_VERSION_HTTP3")));
        assertEquals(Version.HTTP_1_1, Version.of((int) Http.constant("WEIDA_HTTP_VERSION_HTTP11")));
    }

    @Test
    void theProtocolsAndClientAuthenticationsAreTheLibrarys() {
        assertEquals(List.of(0, 1, 2, 3), List.of(Protocol.AUTO.code(), Protocol.HTTP1.code(), Protocol.HTTP2.code(),
                Protocol.HTTP3.code()));
        assertEquals((int) Http.constant("WEIDA_HTTP_CLIENT_AUTH_REQUIRED"), ClientAuth.REQUIRED.code());
        assertEquals(List.of(ClientAuth.NONE, ClientAuth.OPTIONAL, ClientAuth.REQUIRED), List.of(ClientAuth.values()));
    }

    @Test
    void theDefaultLimitsAreTheRustLibrarys() {
        // Limits::DEFAULT, asserted equal in the C crate.
        assertEquals(64 * 1024, Http.DEFAULT_MAX_HEAD_BYTES);
        assertEquals(128, Http.DEFAULT_MAX_FIELDS);
        assertEquals(1024, Http.DEFAULT_MAX_CHUNK_LINE);
        assertEquals(16384, Http.DEFAULT_MAX_FRAME_SIZE);
    }

    // ---- URLs ----

    @Test
    void aUrlReadsBackItsPartsWithTheSchemesDefaultPort() {
        Url url = new Url("http://example.test/a/b?c=d#frag");
        assertEquals(List.of("http", "example.test", 80), List.of(url.scheme(), url.host(), url.port()));
        assertEquals("/a/b?c=d", url.pathAndQuery(), "a fragment is dropped");
        assertEquals("example.test", url.authority());
        assertEquals(443, Url.parse("https://example.test").port());
        assertEquals("/", new Url("https://example.test").pathAndQuery());
    }

    @Test
    void aPortThatIsNotTheDefaultIsInTheAuthority() {
        Url url = new Url("http://127.0.0.1:8080/x");
        assertEquals(8080, url.port());
        assertEquals("127.0.0.1:8080", url.authority());
        assertEquals("http://127.0.0.1:8080/x", url.toString());
    }

    @Test
    void anIpv6HostIsWithoutBracketsAndInBracketsInTheAuthority() {
        Url url = new Url("https://[::1]:8443/");
        assertEquals("::1", url.host());
        assertEquals("[::1]:8443", url.authority());
    }

    @Test
    void aUrlTheClientCannotRequestIsRefusedNamingTheRule() {
        for (String bad : new String[] {"ftp://example.test/", "http://user:pw@example.test/", "example.test",
            "http://exa mple.test/", ""}) {
            HttpException e = assertThrows(HttpException.class, () -> new Url(bad), bad);
            assertEquals("InvalidUrl", e.kind());
            assertNotEquals("", e.getMessage());
        }
        assertThrows(NullPointerException.class, () -> new Url(null));
    }

    @Test
    void aUrlIsAnImmutableValue() {
        Url url = new Url("http://example.test/");
        assertEquals(new Url("http://example.test/"), url);
        assertEquals(new Url("http://example.test/").hashCode(), url.hashCode());
        assertEquals(new Url("http://example.test:80/"), url, "the same URL as the library reads it");
        assertNotEquals(new Url("http://example.test/x"), url);
    }

    // ---- addresses ----

    @Test
    void aBoundAddressIsHostAndPort() {
        assertEquals(new Address("127.0.0.1", 80), Address.parse("127.0.0.1:80"));
        assertEquals(new Address("::1", 443), Address.parse("[::1]:443"));
        assertEquals(1, new Address("", 1).port());
        assertEquals("[::1]:443", new Address("::1", 443).toString());
        assertEquals("127.0.0.1:0", new Address("127.0.0.1", 0).toString());
        assertThrows(IllegalArgumentException.class, () -> new Address("127.0.0.1", 65536));
        assertThrows(IllegalArgumentException.class, () -> new Address("127.0.0.1", -1));
        assertThrows(IllegalArgumentException.class, () -> Address.parse("127.0.0.1"));
        assertThrows(IllegalArgumentException.class, () -> Address.parse("127.0.0.1:http"));
    }
}
