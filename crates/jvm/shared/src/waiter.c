/*
 * The natives of weida-jvm-core's Waiter, one waiter thread per library
 * (Waiter.java): a wake pipe and the library's poll (WAITER_POLL) over the
 * readiness descriptors of the pending waits. POSIX only, as the JVM
 * packages are (docs/libraries/weida-jvm.md section 6).
 */
#include "glue.h"

#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <unistd.h>

/* A non-blocking, close-on-exec pipe: {read end, write end}. */
NATIVE(jlongArray, wakeCreate)(SELF) {
    int fds[2];
    if (pipe(fds) != 0) {
        throw_os(env, "pipe");
        return NULL;
    }
    for (int i = 0; i < 2; i++) {
        if (fcntl(fds[i], F_SETFL, fcntl(fds[i], F_GETFL) | O_NONBLOCK) != 0 ||
            fcntl(fds[i], F_SETFD, FD_CLOEXEC) != 0) {
            throw_os(env, "fcntl");
            close(fds[0]);
            close(fds[1]);
            return NULL;
        }
    }
    jlongArray out = (*env)->NewLongArray(env, 2);
    if (!out) {
        close(fds[0]);
        close(fds[1]);
        return NULL;
    }
    jlong values[2] = {fds[0], fds[1]};
    (*env)->SetLongArrayRegion(env, out, 0, 2, values);
    return out;
}

NATIVE(void, wake)(SELF, jlong fd) {
    char byte = 1;
    ssize_t r;
    do {
        r = write((int)fd, &byte, 1);
    } while (r < 0 && errno == EINTR);
    /* EAGAIN: the pipe is full, so the waiter wakes anyway. */
}

NATIVE(void, drain)(SELF, jlong fd) {
    char buf[64];
    ssize_t r;
    do {
        r = read((int)fd, buf, sizeof buf);
    } while (r > 0 || (r < 0 && errno == EINTR));
}

/* The library's poll over fds[0, n), up to `timeout_ms` (below 0 forever):
 * the number of ready descriptors, each marked in `ready`; -1 on EINTR. */
NATIVE(jint, poll)(SELF, jlongArray fds, jint n, jlong timeout_ms, jbooleanArray ready) {
    WAITER_POLL_ITEM stack[64];
    WAITER_POLL_ITEM *items = stack;
    if ((size_t)n > sizeof stack / sizeof *stack) {
        items = malloc((size_t)n * sizeof *items);
        if (!items) {
            throw_oom(env);
            return 0;
        }
    }
    /* Copied out first: nothing of the Java arrays is held while polling. */
    jlong *fdv = (*env)->GetLongArrayElements(env, fds, NULL);
    if (!fdv) {
        if (items != stack)
            free(items);
        return 0;
    }
    for (jint i = 0; i < n; i++)
        items[i] = (WAITER_POLL_ITEM){fdv[i], WAITER_POLLIN, 0};
    (*env)->ReleaseLongArrayElements(env, fds, fdv, JNI_ABORT);

    int rc = WAITER_POLL(items, (size_t)n, timeout_ms);
    if (rc < 0) {
        if (items != stack)
            free(items);
        if (rc == -WAITER_EINTR)
            return -1;
        throw_error(env, -rc, true, NULL);
        return 0;
    }
    jboolean *rv = (*env)->GetBooleanArrayElements(env, ready, NULL);
    if (rv) {
        for (jint i = 0; i < n; i++)
            rv[i] = items[i].revents ? JNI_TRUE : JNI_FALSE;
        (*env)->ReleaseBooleanArrayElements(env, ready, rv, 0);
    }
    if (items != stack)
        free(items);
    return rc;
}
