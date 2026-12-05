package net.doodleshnookie.weida.mqtt;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.security.cert.X509Certificate;
import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Pem;
import org.junit.jupiter.api.Test;

/**
 * What a CONNECT declares: every option is read back as written, and every
 * refusal happens at construction, where the line that wrote it is the one
 * the stack names. The Python package's tests/unit/test_options.py.
 */
class OptionsTest {
    /** A throwaway self-signed certificate: a trust anchor needs no private key. */
    static final byte[] ANCHOR = ("-----BEGIN CERTIFICATE-----\n"
            + "MIIBdzCCAR6gAwIBAgIUZDrLjHjI2MQ/vX8UOF1lYcNAarQwCgYIKoZIzj0EAwIw\n"
            + "ITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0IGFuY2hvcjAgFw0yNjEyMDUwNDQz\n"
            + "MjBaGA8yMTI2MTExMTA0NDMyMFowITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0\n"
            + "IGFuY2hvcjBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABAZPNArbIIol8+mgTZlJ\n"
            + "5J4uGxxuVMgfEimVdTiYLDYIRIAx+4WNExvUAS89eU3fwU7pW/DIBMFgA3d9PAzu\n"
            + "V9ejMjAwMB0GA1UdDgQWBBTAA2u9auudRqAxfCrsLYi1+lmwVTAPBgNVHRMBAf8E\n"
            + "BTADAQH/MAoGCCqGSM49BAMCA0cAMEQCIC/km4YUCResdfwOFfGjngCkiwp/PkYC\n"
            + "Rfn66GIVLBChAiBcWHsWFOa0JjuB5URU7PgfhUXZmmJWxnFcRxcUpERnSQ==\n"
            + "-----END CERTIFICATE-----\n").getBytes(US_ASCII);

    static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    @Test
    void theDefaultsAreTheProtocols() {
        ConnectOptions options = ConnectOptions.builder().build();
        assertEquals("", options.clientId());
        assertTrue(options.cleanStart());
        assertEquals(60_000, options.keepAliveMillis());
        assertEquals(OptionalLong.empty(), options.sessionExpiryMillis());
        assertFalse(options.requestResponseInformation());
        assertTrue(options.requestProblemInformation());
        assertNull(options.will());
        assertNull(options.tls());
        assertEquals(List.of(), options.userProperties());
        assertEquals(OptionalLong.empty(), options.writeTimeoutMillis());
        assertEquals(OptionalLong.empty(), options.maxInflight());
        assertEquals(OptionalInt.empty(), options.receiveMaximum());
    }

    @Test
    void everyOptionIsReadBackAsWritten() {
        Will will = Will.builder("status/c", bytes("gone")).qos(1).build();
        byte[] password = bytes("secret");
        ConnectOptions options = ConnectOptions.builder("c").cleanStart(false).keepAlive(30_500, TimeUnit.MILLISECONDS)
                .sessionExpiry(5, TimeUnit.MINUTES).userName("alice").password(password).will(will)
                .userProperty("a", "1").userProperty("a", "2").receiveMaximum(7).maximumPacketSize(1 << 20)
                .topicAliasMaximum(4).maxSubscriptionIds(16).maxUserProperties(8).incomingQueue(128)
                .incomingQueueBytes(1 << 20).maxInflight(64).maxInflightBytes(1 << 20).maxAliasBytes(4096)
                .maxAddresses(2).connectTimeout(3, TimeUnit.SECONDS).pingTimeout(2, TimeUnit.SECONDS)
                .writeTimeout(4, TimeUnit.SECONDS).requestResponseInformation(true).requestProblemInformation(false)
                .authenticationMethod("SCRAM").authenticationData(bytes("first")).build();
        assertEquals("c", options.clientId());
        assertFalse(options.cleanStart());
        assertEquals(30_500, options.keepAliveMillis());
        assertEquals(OptionalLong.of(300_000), options.sessionExpiryMillis());
        assertEquals("alice", options.userName());
        assertSame(password, options.password());
        assertSame(will, options.will());
        assertEquals(List.of(ValuesTest.pair("a", "1"), ValuesTest.pair("a", "2")), options.userProperties(),
                "repeats and order survive");
        assertEquals(OptionalInt.of(7), options.receiveMaximum());
        assertEquals(OptionalLong.of(1 << 20), options.maximumPacketSize());
        assertEquals(OptionalInt.of(4), options.topicAliasMaximum());
        assertEquals(OptionalLong.of(16), options.maxSubscriptionIds());
        assertEquals(OptionalLong.of(8), options.maxUserProperties());
        assertEquals(OptionalLong.of(128), options.incomingQueue());
        assertEquals(OptionalLong.of(1 << 20), options.incomingQueueBytes());
        assertEquals(OptionalLong.of(64), options.maxInflight());
        assertEquals(OptionalLong.of(1 << 20), options.maxInflightBytes());
        assertEquals(OptionalLong.of(4096), options.maxAliasBytes());
        assertEquals(OptionalLong.of(2), options.maxAddresses());
        assertEquals(OptionalLong.of(3000), options.connectTimeoutMillis());
        assertEquals(OptionalLong.of(2000), options.pingTimeoutMillis());
        assertEquals(OptionalLong.of(4000), options.writeTimeoutMillis());
        assertTrue(options.requestResponseInformation());
        assertFalse(options.requestProblemInformation());
        assertEquals("SCRAM", options.authenticationMethod());
        assertArrayEquals(bytes("first"), options.authenticationData());
    }

    @Test
    void optionsAreImmutable() {
        ConnectOptions.Builder builder = ConnectOptions.builder("c").userProperty("a", "1");
        ConnectOptions options = builder.build();
        builder.userProperty("b", "2").cleanStart(false);
        assertEquals(1, options.userProperties().size(), "a later change to the builder is not the options'");
        assertTrue(options.cleanStart());
        assertThrows(UnsupportedOperationException.class, () -> options.userProperties().clear());
    }

    @Test
    void aReceiveMaximumOfZeroIsRefusedByTheLibrary() {
        // The Receive Maximum is 1 to 65535 (3.1.2.11.3). The library says
        // so, and the refusal is thrown at the line that wrote it.
        MqttException e = assertThrows(MqttException.class,
                () -> ConnectOptions.builder("c").receiveMaximum(0).build());
        assertEquals(MqttException.Code.CONFIGURATION, e.code());
        assertEquals("Configuration", e.kind());
    }

    @Test
    void aValueTheCTypeCannotHoldIsRefused() {
        ConnectOptions.Builder builder = ConnectOptions.builder("c");
        assertThrows(IllegalArgumentException.class, () -> builder.receiveMaximum(1 << 16));
        assertThrows(IllegalArgumentException.class, () -> builder.maximumPacketSize(1L << 32));
        assertThrows(IllegalArgumentException.class, () -> builder.incomingQueue(-1));
        assertThrows(IllegalArgumentException.class, () -> builder.topicAliasMaximum(-1));
        // A u64 bound beyond an int is a long.
        builder.incomingQueueBytes(1L << 40).build();
    }

    @Test
    void aMissingValueIsANullPointerException() {
        assertThrows(NullPointerException.class, () -> ConnectOptions.builder(null));
        assertThrows(NullPointerException.class, () -> ConnectOptions.builder("c").userProperty(null, "v"));
        assertThrows(NullPointerException.class, () -> new Message(null, null));
        assertThrows(NullPointerException.class, () -> Tls.builder().ca((byte[]) null));
    }

    @Test
    void aStringWithANullCharacterIsRefusedNotTruncated() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> ConnectOptions.builder("a\0b"));
        assertTrue(e.getMessage().startsWith("clientId"), e.getMessage());
    }

    @Test
    void aWillIsReadBackAsWritten() {
        Will will = Will.builder("status/c", bytes("gone")).qos(2).retain(true).delay(5, TimeUnit.SECONDS)
                .messageExpiry(1, TimeUnit.MINUTES).contentType("text/plain").responseTopic("status/ack")
                .correlationData(bytes("w")).build();
        assertEquals("status/c", will.topic());
        assertArrayEquals(bytes("gone"), will.payload());
        assertEquals(2, will.qos());
        assertTrue(will.retain());
        assertEquals(OptionalLong.of(5000), will.delayMillis());
        assertEquals(OptionalLong.of(60_000), will.messageExpiryMillis());
        assertEquals("text/plain", will.contentType());
        assertEquals("status/ack", will.responseTopic());
        assertArrayEquals(bytes("w"), will.correlationData());
    }

    @Test
    void theWillPayloadDefaultsToEmpty() {
        assertArrayEquals(new byte[0], new Will("status/c", null).payload());
        assertEquals(OptionalLong.empty(), new Will("status/c", null).delayMillis());
    }

    @Test
    void aTrustAnchorIsEnoughToBuildTheOptions() {
        ConnectOptions options = ConnectOptions.builder("c")
                .tls(Tls.builder().ca(ANCHOR).serverName("localhost").build()).build();
        assertEquals("localhost", options.tls().serverName());
        assertTrue(options.tls().verify());
        assertNull(options.tls().identityChain());
    }

    @Test
    void anchorsAreAListInOrder() {
        assertEquals(List.of(ANCHOR), Tls.builder().ca(ANCHOR).build().ca());
        Tls two = Tls.builder().ca(ANCHOR).caFile("/etc/ssl/ca.pem").build();
        assertSame(ANCHOR, two.ca().get(0));
        assertEquals("/etc/ssl/ca.pem", two.ca().get(1));
        assertEquals(List.of(), Tls.builder().build().ca());
    }

    @Test
    void anX509CertificateIsAnAnchor() throws Exception {
        X509Certificate certificate = Pem.parseCertificates(ANCHOR)[0];
        ConnectOptions.builder("c").tls(Tls.builder().ca(certificate).serverName("localhost").build()).build();
    }

    @Test
    void verifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt() {
        // It could only fail every handshake.
        assertThrows(MqttException.class, () -> ConnectOptions.builder("c").tls(Tls.builder().build()).build());
    }

    @Test
    void notVerifyingNeedsNoAnchor() {
        ConnectOptions.builder("c").tls(Tls.builder().verify(false).build()).build();
    }

    @Test
    void textThatIsNotPemIsRefused() {
        byte[] notPem = bytes("-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n");
        assertThrows(MqttException.class,
                () -> ConnectOptions.builder("c").tls(Tls.builder().ca(notPem).build()).build());
    }

    @Test
    void aServerNameThatIsNeitherADnsNameNorAnAddressIsRefused() {
        assertThrows(MqttException.class, () -> ConnectOptions.builder("c")
                .tls(Tls.builder().ca(ANCHOR).serverName("not a name!").build()).build());
    }

    @Test
    void theShapeOfTheArgumentsIsChecked() {
        assertThrows(NullPointerException.class, () -> Tls.builder().ca((X509Certificate) null));
        assertThrows(NullPointerException.class, () -> Tls.builder().identity(ANCHOR, null));
        assertThrows(NullPointerException.class, () -> Tls.builder().identity(new X509Certificate[] {null}, null));
        assertThrows(IllegalArgumentException.class, () -> Tls.builder().serverName("local\0host"));
    }
}
