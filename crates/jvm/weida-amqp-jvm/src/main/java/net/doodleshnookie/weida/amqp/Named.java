package net.doodleshnookie.weida.amqp;

/**
 * An enumeration of the C ABI as the specification spells it: each constant
 * has the library's value ({@code WEIDA_AMQP_<TYPE>_<VARIANT>}, the wire
 * value where the protocol has one) and its name in the specification
 * ({@code "unsettled-state"}).
 */
interface Named {
    /** The library's constant. */
    int value();

    /** The name the specification gives it, e.g. {@code "link-detach"}. */
    String specName();
}
