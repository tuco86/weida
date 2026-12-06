package net.doodleshnookie.weida.zmq;

import java.util.OptionalLong;

/**
 * What the kernel says about a local {@code ipc://} peer: its user id, group
 * id and process id. An observation, never an identity the peer asserted and
 * never a reason to authorize. Immutable.
 */
public final class Credentials {
    private final long uid;
    private final long gid;
    private final long pid;

    Credentials(long uid, long gid, long pid) {
        this.uid = uid;
        this.gid = gid;
        this.pid = pid;
    }

    /** The credentials of the natives' three values, {@code null} where {@code uid} is negative (none). */
    static Credentials of(long uid, long gid, long pid) {
        return uid < 0 ? null : new Credentials(uid, gid, pid);
    }

    public long uid() {
        return uid;
    }

    public long gid() {
        return gid;
    }

    /** The process id, empty where the platform reports none. */
    public OptionalLong pid() {
        return pid < 0 ? OptionalLong.empty() : OptionalLong.of(pid);
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof Credentials)) {
            return false;
        }
        Credentials that = (Credentials) other;
        return that.uid == uid && that.gid == gid && that.pid == pid;
    }

    @Override
    public int hashCode() {
        return (int) (uid * 31 * 31 + gid * 31 + pid);
    }

    @Override
    public String toString() {
        return "Credentials(uid=" + uid + ", gid=" + gid + (pid < 0 ? "" : ", pid=" + pid) + ")";
    }
}
