package net.doodleshnookie.weida.amqp;

import net.doodleshnookie.weida.core.Library;

/**
 * weida-amqp's JNI library ({@code src/main/c/weida_amqp_jni.c}) and the
 * libweida_amqp it opens, the one {@link Library} of this package: its static
 * natives are one per function of {@code weida_amqp.h} (a few over two);
 * its instance natives, the overrides of {@link Library}, are the shared JNI
 * sources' (crates/jvm/shared/src). Handles are the C pointers as
 * {@code long}. No method blocks except {@link #poll}: every op wait and
 * event take passes {@code timeout_ms = 0}. {@code -WEIDA_AMQP_EAGAIN} is
 * returned, not thrown: an op wait returning a handle returns 0, one
 * returning nothing 0 (again) or 1 (done); an event take returns 0 (again),
 * {@link #NONE} (the end) or the event; an accessor of a link or a session,
 * which answers again while an operation of the same object runs, returns 0
 * (again) or {@link #NONE} for a handle, {@link #AGAIN_NUMBER} or -1 (none)
 * for a number, -1 for a flag. Any other failure throws an
 * {@link AmqpException}.
 *
 * <p>A value the library hands out is a handle read through the getters
 * here and dropped through its kind ({@link #release}); a value the package
 * builds is a builder handle filled through the setters and dropped once the
 * call that needs it returned.
 */
final class Native extends Library {
    /** Loaded and opened with the first use of this class (the loader rule of {@link Library#open}). */
    static final Native LIBRARY = open(new Native());

    /** What an accessor or an event take returns where there is nothing: none, or the end. */
    static final long NONE = -1;

    /** What an accessor of a number returns while an operation of the object runs. */
    static final long AGAIN_NUMBER = -2;

    private Native() {
        super("weida-amqp", "weida_amqp");
    }

    @Override
    protected native String expectedVersion();

    @Override
    protected native void load(String path);

    @Override
    protected native void drop(int kind, long handle);

    @Override
    protected native long fd(int kind, long handle);

    @Override
    protected native long[] wakeCreate();

    @Override
    protected native void wake(long fd);

    @Override
    protected native void drain(long fd);

    @Override
    protected native int poll(long[] fds, int n, long timeoutMs, boolean[] ready);

    @Override
    protected RuntimeException error(int code) {
        return AmqpException.of(code);
    }

    @Override
    protected void systemLoad(String path) {
        System.load(path);
    }

    @Override
    protected void systemLoadLibrary(String name) {
        System.loadLibrary(name);
    }

    /** Drops a handle of {@code kind} that no Java object owns: a builder, or a value once it was copied out. */
    static void release(int kind, long handle) {
        LIBRARY.drop(kind, handle);
    }

    // ---- the library ----

    static native String version();

    static native String strerror(int code);

    static native String unmappedChannelCondition();

    /** The name of every constant of {@code weida_amqp.h}, in its order; {@link #constantValues} their values. */
    static native String[] constantNames();

    static native long[] constantValues();

    // ---- TLS ----

    static native long tlsClientNew();

    static native void tlsClientAddAnchorsPem(long tls, byte[] pem);

    static native void tlsClientAddAnchorsPath(long tls, String path);

    static native void tlsClientSetServerName(long tls, String name);

    static native void tlsClientSetVerify(long tls, boolean verify);

    static native void tlsClientSetIdentityPem(long tls, byte[] chain, byte[] key);

    // ---- connection options ----

    static native long connectionOptionsNew(String containerId);

    /** {@code null} for none. */
    static native void connectionOptionsSetHostname(long options, String hostname);

    static native void connectionOptionsSetMaxFrameSize(long options, long size);

    static native void connectionOptionsSetChannelMax(long options, int channelMax);

    /** -1 for none. */
    static native void connectionOptionsSetIdleTimeOutMs(long options, long ms);

    static native void connectionOptionsSetHandshakeTimeoutMs(long options, long ms);

    static native void connectionOptionsSetCloseBudgetMs(long options, long ms);

    static native void connectionOptionsSetWriteTimeoutMs(long options, long ms);

    static native void connectionOptionsSetMaxResolvedAddresses(long options, long n);

    static native void connectionOptionsAddOfferedCapability(long options, String capability);

    static native void connectionOptionsAddDesiredCapability(long options, String capability);

    static native void connectionOptionsSetSaslAnonymous(long options);

    /** {@code authzid} {@code null} for none. */
    static native void connectionOptionsSetSaslExternal(long options, String authzid);

    static native void connectionOptionsSetSaslPlain(long options, String user, String password);

    static native void connectionOptionsSetTls(long options, long tls);

    static native void connectionOptionsSetTlsMode(long options, int mode);

    static native void connectionOptionsSetTlsServerName(long options, String name);

    static native void connectionOptionsValidate(long options);

    static native String connectionOptionsContainerId(long options);

    static native String connectionOptionsHostname(long options);

    static native long connectionOptionsMaxFrameSize(long options);

    static native int connectionOptionsChannelMax(long options);

    /** -1 for none. */
    static native long connectionOptionsIdleTimeOutMs(long options);

    /** -1 for none. */
    static native long connectionOptionsAdvertisedIdleTimeOutMs(long options);

    static native String[] connectionOptionsOfferedCapabilities(long options);

    static native String[] connectionOptionsDesiredCapabilities(long options);

    static native int connectionOptionsTlsMode(long options);

    static native String connectionOptionsTlsServerName(long options);

    static native String connectionOptionsSaslMechanism(long options);

    static native String connectionOptionsSaslUsername(long options);

    static native String connectionOptionsSaslAuthzid(long options);

    static native boolean connectionOptionsHasTls(long options);

    static native long connectionOptionsMaxSessions(long options);

    static native long connectionOptionsHandshakeTimeoutMs(long options);

    static native long connectionOptionsCloseBudgetMs(long options);

    static native long connectionOptionsWriteTimeoutMs(long options);

    static native long connectionOptionsMaxResolvedAddresses(long options);

    // ---- connecting and the connection ----

    /** Makes a context of {@code threads} worker threads, starts the connect on it and drops the context: the op. */
    static native long connect(long threads, String host, int port, long options);

    /** The connection, 0 for again. */
    static native long connectOpWait(long op);

    /** {@code options} 0 for the defaults. */
    static native long connectionBegin(long connection, long options);

    /** The session, 0 for again. */
    static native long beginOpWait(long op);

    /** {@code condition} and {@code description} {@code null} for none. */
    static native long connectionClose(long connection, String condition, String description);

    static native int closeOpWait(long op);

    static native long connectionClosed(long connection);

    /** The state the connection left to, 0 for again. */
    static native long closedOpWait(long op);

    static native long connectionRemote(long connection);

    static native long connectionGetOptions(long connection);

    static native long connectionState(long connection);

    static native String remoteOpenContainerId(long remote);

    static native String remoteOpenHostname(long remote);

    static native long remoteOpenMaxFrameSize(long remote);

    static native int remoteOpenChannelMax(long remote);

    static native long remoteOpenOutgoingFrameSize(long remote);

    static native String[] remoteOpenOfferedCapabilities(long remote);

    static native String[] remoteOpenDesiredCapabilities(long remote);

    /** -1 for none. */
    static native long remoteOpenIdleTimeOutMs(long remote);

    static native int stateKind(long state);

    static native boolean stateIsUsable(long state);

    /** {name, description}, {@code null} for none. */
    static native String[] stateCondition(long state);

    static native String stateFailure(long state);

    // ---- session options ----

    static native long sessionOptionsNew();

    static native void sessionOptionsSetIncomingWindow(long options, long window);

    static native void sessionOptionsSetOutgoingWindow(long options, long window);

    static native void sessionOptionsSetHandleMax(long options, long handleMax);

    static native void sessionOptionsAddOfferedCapability(long options, String capability);

    static native void sessionOptionsAddDesiredCapability(long options, String capability);

    // ---- termini ----

    static native long sourceNew();

    static native void sourceSetAddress(long source, String address);

    static native void sourceSetDurable(long source, int durable);

    static native void sourceSetExpiryPolicy(long source, int policy);

    static native void sourceSetTimeout(long source, long seconds);

    static native void sourceSetDynamic(long source, boolean dynamic);

    static native void sourceSetDynamicNodeProperties(long source, byte[] encoded);

    static native void sourceSetDistributionMode(long source, int mode);

    static native void sourceSetFilter(long source, byte[] encoded);

    static native void sourceSetDefaultOutcome(long source, byte[] encoded);

    static native void sourceAddOutcome(long source, String outcome);

    static native void sourceAddCapability(long source, String capability);

    static native byte[] sourceEncode(long source);

    static native long sourceDecode(byte[] encoded);

    static native String sourceAddress(long source);

    static native int sourceDurable(long source);

    static native int sourceExpiryPolicy(long source);

    static native long sourceTimeout(long source);

    static native boolean sourceDynamic(long source);

    static native byte[] sourceDynamicNodeProperties(long source);

    /** -1 for none. */
    static native int sourceDistributionMode(long source);

    static native byte[] sourceFilter(long source);

    static native byte[] sourceDefaultOutcome(long source);

    static native String[] sourceOutcomes(long source);

    static native String[] sourceCapabilities(long source);

    static native long targetNew();

    static native void targetSetAddress(long target, String address);

    static native void targetSetDurable(long target, int durable);

    static native void targetSetExpiryPolicy(long target, int policy);

    static native void targetSetTimeout(long target, long seconds);

    static native void targetSetDynamic(long target, boolean dynamic);

    static native void targetSetDynamicNodeProperties(long target, byte[] encoded);

    static native void targetAddCapability(long target, String capability);

    static native byte[] targetEncode(long target);

    static native long targetDecode(byte[] encoded);

    static native String targetAddress(long target);

    static native int targetDurable(long target);

    static native int targetExpiryPolicy(long target);

    static native long targetTimeout(long target);

    static native boolean targetDynamic(long target);

    static native byte[] targetDynamicNodeProperties(long target);

    static native String[] targetCapabilities(long target);

    // ---- link options ----

    /** {@code target} 0 for the anonymous terminus. */
    static native long linkOptionsSender(String name, long target);

    /** {@code source} 0 for the default terminus. */
    static native long linkOptionsReceiver(String name, long source);

    static native void linkOptionsSetSource(long options, long source);

    static native void linkOptionsSetTarget(long options, long target);

    static native void linkOptionsSetSndSettleMode(long options, int mode);

    static native void linkOptionsSetRcvSettleMode(long options, int mode);

    static native void linkOptionsSetMaxMessageSize(long options, long size);

    static native void linkOptionsSetInitialDeliveryCount(long options, long count);

    static native void linkOptionsAddOfferedCapability(long options, String capability);

    static native void linkOptionsAddDesiredCapability(long options, String capability);

    static native void linkOptionsValidate(long options);

    static native String linkOptionsName(long options);

    static native int linkOptionsRole(long options);

    static native int linkOptionsSndSettleMode(long options);

    static native int linkOptionsRcvSettleMode(long options);

    static native long linkOptionsInitialDeliveryCount(long options);

    static native String[] linkOptionsOfferedCapabilities(long options);

    static native String[] linkOptionsDesiredCapabilities(long options);

    /** A copy of the source, 0 for none. */
    static native long linkOptionsSource(long options);

    /** A copy of the target, 0 for none. */
    static native long linkOptionsTarget(long options);

    /** -1 for none. */
    static native long linkOptionsMaxMessageSize(long options);

    // ---- the session ----

    static native long sessionAttach(long session, long options);

    /** The link, 0 for again. */
    static native long attachOpWait(long op);

    static native long sessionFlow(long session, boolean echo);

    static native int flowOpWait(long op);

    static native long sessionEnd(long session, String condition, String description);

    static native int endOpWait(long op);

    static native int sessionOutgoingChannel(long session);

    /** {@link #AGAIN_NUMBER} for again, -1 before the answering begin. */
    static native long sessionIncomingChannel(long session);

    /** 0 for again. */
    static native long sessionGetState(long session);

    /** 0 for again. */
    static native long sessionWindows(long session);

    /** -1 for again. */
    static native int sessionMaySend(long session);

    /** 0 for again, {@link #NONE} once the session has ended and every event was taken. */
    static native long sessionNextEvent(long session);

    static native int sessionStateKind(long state);

    static native boolean sessionStateIsUsable(long state);

    static native boolean sessionStateIsDiscarding(long state);

    static native String[] sessionStateCondition(long state);

    static native int sessionEventKind(long event);

    static native String[] sessionEventCondition(long event);

    static native long windowsNextIncomingId(long windows);

    static native long windowsIncomingWindow(long windows);

    static native long windowsNextOutgoingId(long windows);

    static native long windowsOutgoingWindow(long windows);

    static native long windowsRemoteIncomingWindow(long windows);

    static native long windowsRemoteOutgoingWindow(long windows);

    static native boolean windowsSeenRemoteBegin(long windows);

    static native boolean windowsMaySend(long windows);

    /** -1 before the peer's begin. */
    static native long windowsWireNextIncomingId(long windows);

    // ---- messages ----

    static native long messageNewData(byte[] data);

    static native long messageNewValue(byte[] encoded);

    static native void messageSetDurable(long message, boolean durable);

    static native void messageSetPriority(long message, int priority);

    static native void messageSetTtlMs(long message, long ms);

    static native void messageSetFirstAcquirer(long message, boolean first);

    static native void messageSetDeliveryCount(long message, long count);

    static native void messageSetTo(long message, String to);

    static native void messageSetSubject(long message, String subject);

    static native void messageSetReplyTo(long message, String replyTo);

    static native void messageSetContentType(long message, String contentType);

    static native void messageSetContentEncoding(long message, String contentEncoding);

    static native void messageSetGroupId(long message, String groupId);

    static native void messageSetReplyToGroupId(long message, String replyToGroupId);

    static native void messageSetUserId(long message, byte[] userId);

    static native void messageSetAbsoluteExpiryTime(long message, long ms);

    static native void messageSetCreationTime(long message, long ms);

    static native void messageSetGroupSequence(long message, long sequence);

    /** The ulong's 64 bits. */
    static native void messageSetMessageIdUlong(long message, long id);

    static native void messageSetMessageIdUuid(long message, byte[] octets);

    static native void messageSetMessageIdBinary(long message, byte[] id);

    static native void messageSetMessageIdString(long message, String id);

    static native void messageSetCorrelationIdUlong(long message, long id);

    static native void messageSetCorrelationIdUuid(long message, byte[] octets);

    static native void messageSetCorrelationIdBinary(long message, byte[] id);

    static native void messageSetCorrelationIdString(long message, String id);

    static native void messageSetPropertyEncoded(long message, String key, byte[] encoded);

    static native void messageSetDeliveryAnnotations(long message, byte[] encoded);

    static native void messageSetMessageAnnotations(long message, byte[] encoded);

    static native void messageSetFooter(long message, byte[] encoded);

    static native byte[] messageEncode(long message);

    /** The message, with its bare message at {@code bare[0]} of length {@code bare[1]}. */
    static native long messageDecode(byte[] data, long[] bare);

    static native boolean messageHasHeader(long message);

    static native boolean messageDurable(long message);

    static native int messagePriority(long message);

    /** -1 for none. */
    static native long messageTtlMs(long message);

    static native boolean messageFirstAcquirer(long message);

    static native long messageDeliveryCount(long message);

    static native String messageTo(long message);

    static native String messageSubject(long message);

    static native String messageReplyTo(long message);

    static native String messageContentType(long message);

    static native String messageContentEncoding(long message);

    static native String messageGroupId(long message);

    static native String messageReplyToGroupId(long message);

    static native byte[] messageUserId(long message);

    /** True with the milliseconds in {@code out[0]}, false for none. */
    static native boolean messageAbsoluteExpiryTime(long message, long[] out);

    /** True with the milliseconds in {@code out[0]}, false for none. */
    static native boolean messageCreationTime(long message, long[] out);

    /** -1 for none. */
    static native long messageGroupSequence(long message);

    /** The {@code WEIDA_AMQP_MESSAGE_ID_*} kind, negative for none. */
    static native int messageIdKind(long message);

    static native long messageIdUlong(long message);

    static native byte[] messageIdUuid(long message);

    static native byte[] messageIdBinary(long message);

    static native String messageIdString(long message);

    static native int correlationIdKind(long message);

    static native long correlationIdUlong(long message);

    static native byte[] correlationIdUuid(long message);

    static native byte[] correlationIdBinary(long message);

    static native String correlationIdString(long message);

    static native boolean messageHasApplicationProperties(long message);

    static native int messagePropertyCount(long message);

    static native String messagePropertyKey(long message, int index);

    static native byte[] messagePropertyEncoded(long message, int index);

    static native byte[] messageDeliveryAnnotations(long message);

    static native byte[] messageMessageAnnotations(long message);

    static native byte[] messageFooter(long message);

    static native int messageBodyKind(long message);

    static native int messageBodyCount(long message);

    static native byte[] messageBodyData(long message, int index);

    static native byte[] messageBodyEncoded(long message, int index);

    // ---- outcomes ----

    static native long outcomeNew(int kind);

    static native void outcomeSetError(long outcome, String condition, String description);

    /** 1, 0 or -1 for none. */
    static native void outcomeSetDeliveryFailed(long outcome, int flag);

    /** 1, 0 or -1 for none. */
    static native void outcomeSetUndeliverableHere(long outcome, int flag);

    static native void outcomeSetMessageAnnotations(long outcome, byte[] encoded);

    static native int outcomeKind(long outcome);

    static native String outcomeName(long outcome);

    static native boolean outcomeMayBeRedelivered(long outcome);

    static native boolean outcomeIncrementsDeliveryCount(long outcome);

    /** {condition, description}, {@code null} for none. */
    static native String[] outcomeError(long outcome);

    /** 1, 0 or -1 where the peer left it unset. */
    static native int outcomeDeliveryFailed(long outcome);

    /** 1, 0 or -1 where the peer left it unset. */
    static native int outcomeUndeliverableHere(long outcome);

    static native byte[] outcomeMessageAnnotations(long outcome);

    // ---- the link: operations ----

    static native long linkGrantCredit(long link, long credit);

    static native int grantCreditOpWait(long op);

    static native long linkDrain(long link);

    static native int drainOpWait(long op);

    static native long linkStop(long link);

    static native int stopOpWait(long op);

    static native long linkReplenishSessionWindow(long link);

    static native int replenishSessionWindowOpWait(long op);

    static native long linkAccept(long link, long deliveryId);

    static native int acceptOpWait(long op);

    static native long linkReject(long link, long deliveryId, String condition, String description);

    static native int rejectOpWait(long op);

    static native long linkRelease(long link, long deliveryId);

    static native int releaseOpWait(long op);

    /** Each flag 1, 0 or -1 for none. */
    static native long linkModify(long link, long deliveryId, int deliveryFailed, int undeliverableHere);

    static native int modifyOpWait(long op);

    static native long linkSettle(long link, long first, long last, long outcome);

    static native int settleOpWait(long op);

    static native long linkSettled(long link, long deliveryId);

    /** The outcome, 0 for again. */
    static native long settledOpWait(long op);

    static native long linkSend(long link, long message);

    /** What the send reported, 0 for again. */
    static native long sendOpWait(long op);

    static native long linkSendPayload(long link, byte[] payload);

    /** What the send reported, 0 for again. */
    static native long sendPayloadOpWait(long op);

    static native long linkDetach(long link, boolean closed, String condition, String description);

    static native int detachOpWait(long op);

    // ---- the link: accessors and the event take ----

    static native String linkName(long link);

    static native int linkRole(long link);

    static native long linkOutputHandle(long link);

    /** {@link #AGAIN_NUMBER} for again, -1 before the answering attach. */
    static native long linkInputHandle(long link);

    /** 0 for again. */
    static native long linkGetState(long link);

    /** 0 for again, {@link #NONE} before the answering attach. */
    static native long linkNegotiated(long link);

    /** 0 for again, {@link #NONE} for none. */
    static native long linkRemoteSource(long link);

    /** 0 for again, {@link #NONE} for none. */
    static native long linkRemoteTarget(long link);

    /** 0 for again. */
    static native long linkCredit(long link);

    /** -1 for again. */
    static native int linkMaySend(long link);

    /** 0 for again. */
    static native long linkUnsettled(long link);

    /** 0 for again, {@link #NONE} once the link has detached and every event was taken. */
    static native long linkNextEvent(long link);

    /** 0 for again, {@link #NONE} once the link has detached and every delivery was taken. */
    static native long linkNextDelivery(long link);

    static native int linkStateKind(long state);

    static native boolean linkStateIsUsable(long state);

    static native String[] linkStateCondition(long state);

    static native int negotiatedSndSettleMode(long negotiated);

    static native int negotiatedRcvSettleMode(long negotiated);

    /** A copy, 0 for none. */
    static native long negotiatedRemoteSource(long negotiated);

    /** A copy, 0 for none. */
    static native long negotiatedRemoteTarget(long negotiated);

    /** -1 for none. */
    static native long negotiatedRemoteMaxMessageSize(long negotiated);

    static native String[] negotiatedRemoteOfferedCapabilities(long negotiated);

    static native int creditRole(long credit);

    static native long creditDeliveryCount(long credit);

    static native long creditLinkCredit(long credit);

    static native long creditAvailable(long credit);

    static native boolean creditDrain(long credit);

    static native long creditDeliveryLimit(long credit);

    static native boolean creditMaySend(long credit);

    static native long deliveryId(long delivery);

    static native byte[] deliveryTag(long delivery);

    static native long deliveryMessageFormat(long delivery);

    static native boolean deliverySettled(long delivery);

    static native long deliveryHandle(long delivery);

    static native byte[] deliveryPayload(long delivery);

    static native long sentDeliveryId(long sent);

    static native byte[] sentDeliveryTag(long sent);

    static native long sentFrames(long sent);

    static native boolean sentSettled(long sent);

    static native int unsettledLen(long unsettled);

    static native long unsettledAt(long unsettled, int index);

    static native long pendingDeliveryId(long pending);

    static native byte[] pendingDeliveryTag(long pending);

    /** An outcome, 0 for none. */
    static native long pendingOurs(long pending);

    /** An outcome, 0 for none. */
    static native long pendingTheirs(long pending);

    static native boolean pendingSettledHere(long pending);

    static native boolean pendingSettledThere(long pending);

    static native int linkEventKind(long event);

    /** The delivery, 0 for an event of another kind. */
    static native long linkEventDelivery(long event);

    /** The outcome with the delivery-id in {@code out[0]} and settled (1) in {@code out[1]}; 0 for another kind. */
    static native long linkEventOutcome(long event, long[] out);

    /** The credit, 0 for an event of another kind. */
    static native long linkEventCredit(long event);

    static native String[] linkEventCondition(long event);
}
