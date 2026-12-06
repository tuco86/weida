package net.doodleshnookie.weida.zmq;

/**
 * A socket a device ({@link Zmq#proxyAsync}, {@link Zmq#proxySteerableAsync})
 * may forward between: every socket type but REQ and REP, whose alternation
 * only the application can drive, so the compiler refuses those. The nine
 * socket classes of this package implement it; another implementation is
 * refused with an {@link IllegalArgumentException}.
 */
public interface DeviceEnd {}
