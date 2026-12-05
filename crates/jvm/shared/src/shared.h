/*
 * What every JNI library in crates/jvm shares (crates/jvm/shared/README.md,
 * "A JNI library's C side"): the headers in the order they need; the natives
 * every package's Native class declares as the overrides of weida-jvm-core's
 * Library (shared.c: drop, fd and JNI_OnLoad; waiter.c: the wake pipe and
 * poll; load.c: load and expectedVersion); and the helpers a package's glue
 * uses: the error object, the status checks and the conversions of values in
 * and out. The shared build (build.sh) compiles the files of this directory
 * into each JNI library, with the loader stub of the library's C crate
 * (src/<library>_dyn.c) and the kind tables it generates from the package's
 * src/main/kinds.txt (kinds.c: kind_drop and kind_fd).
 *
 * A package's src/main/c/glue.h includes this header first, then its
 * library's stub header (<library>_dyn.h, in place of <library>.h), and
 * defines what the shared files use (each includes "glue.h"):
 *   NATIVE_PREFIX     the JNI name prefix of its Native class, e.g.
 *                     Java_net_doodleshnookie_weida_Native_
 *   WAITER_POLL       the library's poll function, e.g. weida_poll
 *   WAITER_POLL_ITEM  its poll item type, e.g. weida_poll_item
 *   WAITER_POLLIN     its readable flag, e.g. WEIDA_POLLIN
 *   WAITER_EINTR      its interrupted code, e.g. WEIDA_EINTR
 *   WAITER_EIO        its I/O failure code, e.g. WEIDA_EIO (a wake pipe that
 *                     cannot be made)
 *   LOADER_LOAD       the stub's load function, e.g. weida_dyn_load
 *   LOADER_VERSION    the version the stub expects, e.g.
 *                     WEIDA_DYN_EXPECTED_VERSION (the build defines it)
 * with a static assertion that its library's own codes are the shared
 * ABI_E*. Its glue defines glue_init and throw_error (declared below) and
 * one function per static native of its Native class.
 */
#ifndef WEIDA_JVM_SHARED_H
#define WEIDA_JVM_SHARED_H

#define _POSIX_C_SOURCE 200809L

#include <jni.h>

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/* Every name below stays inside the JNI library: two of them in one process
 * each have their own, and none binds to another's. The JNI functions are
 * JNIEXPORT, which overrides this. */
#if defined(__GNUC__)
#pragma GCC visibility push(hidden)
#endif

/* The C ABI's own status codes, the same in every library (docs/c/README.md
 * R9) and in weida-jvm-core's NativeException; each package checks its
 * header's against these. */
#define ABI_EAGAIN 100
#define ABI_EINTR 101
#define ABI_EINVAL 102
#define ABI_ECLOSED 103
#define ABI_EPANIC 104

#define UNUSED __attribute__((unused))

/* One native of the package's Native class: NATIVE(jlong, runtimeOwned)
 * is Java_..._Native_runtimeOwned. */
#define JNI_CAT_(a, b) a##b
#define JNI_CAT(a, b) JNI_CAT_(a, b)
#define NATIVE(ret, name) JNIEXPORT ret JNICALL JNI_CAT(NATIVE_PREFIX, name)
/* The first parameters of a static native, and of an instance one (the
 * overrides of Library, on the one Native object). */
#define ENV JNIEnv *env UNUSED, jclass cls UNUSED
#define SELF JNIEnv *env UNUSED, jobject self UNUSED

/* Handles cross as jlong, the C pointer. */
#define PTR(type, h) ((type *)(intptr_t)(h))
#define HANDLE(p) ((jlong)(intptr_t)(p))

/* ---- provided by the package (its glue) ---- */

/* Caches what its throw_error needs (its exception class and constructor),
 * called from JNI_OnLoad; false with an exception pending. Calls nothing of
 * its library, which is not open yet. */
bool glue_init(JNIEnv *env);

/* Throws the package's exception of `code` (positive). With `message`
 * NULL it carries, when `record` is true, the library's thread-local record
 * of the call that just failed on this thread (the ABI's own codes record
 * too: a panic's text, which argument was NULL), read before any Java runs;
 * else the library's text for `code`. With `message`, that text and no
 * record. */
void throw_error(JNIEnv *env, int code, bool record, const char *message);

/* ---- provided by the generated kinds.c ---- */

/* Releases a handle of `kind` (the package's Kind constants); an unknown
 * kind is left alone. */
void kind_drop(jint kind, jlong handle);

/* The readiness descriptor of a handle of `kind`: false for a kind without
 * one; else true with the library's status in *rc and the descriptor in *fd. */
bool kind_fd(jint kind, jlong handle, int *rc, int64_t *fd);

/* ---- errors (shared.c) ---- */

/* True for a non-negative status; otherwise throws the error of `rc` with
 * its record and returns false. */
bool check(JNIEnv *env, int rc);

/* What a try or op wait returned, as the Java layer takes it: false and
 * nothing thrown for -ABI_EAGAIN (the native returns its "again" value),
 * false with the error thrown for another negative `rc`, else true. Call the
 * library in a statement of its own and pass its `rc`, then read what it
 * wrote: in `settled(env, f(&out)) ? HANDLE(out) : 0` the `?:` orders the
 * read after the call, but in a function's argument list (`g(env, f(&out),
 * out)`) the order in which C evaluates the arguments is unspecified, and gcc
 * on x86-64 reads `out` before `f` has written it. */
bool settled(JNIEnv *env, int rc);

/* Throws the package's exception of `code` (positive) that no C call
 * reported, so without a record: `message`, or the library's text for NULL. */
void throw_code(JNIEnv *env, int code, const char *message);

/* Throws OutOfMemoryError, unless an exception is already pending. */
void throw_oom(JNIEnv *env);

/* Throws the package's WAITER_EIO error "<what>: <strerror(errno)>". */
void throw_os(JNIEnv *env, const char *what);

/* ---- values (shared.c) ---- */

/* `len` bytes of UTF-8 as a Java string, decoded here because NewStringUTF
 * takes modified UTF-8: a supplementary character becomes a surrogate pair,
 * an interior NUL stays U+0000, a malformed sequence becomes U+FFFD. NULL
 * for NULL, and NULL with a pending exception when memory runs out. */
jstring string_of(JNIEnv *env, const char *text, size_t len);

/* string_of up to the NUL; NULL for NULL. */
jstring cstring(JNIEnv *env, const char *text);

/* A Java string as NUL-terminated UTF-8 in `*out`, to be freed with free().
 * NULL stays NULL (the library refuses it with EINVAL where it needs one).
 * False with a pending exception when the string holds a NUL, which a C
 * string cannot carry (EINVAL), or memory runs out. A lone surrogate becomes
 * U+FFFD. */
bool utf8_of(JNIEnv *env, jstring str, char **out);

/* A String[] as `*n` NUL-terminated UTF-8 strings in `*out` (utf8_of each;
 * a null element stays NULL), freed with free_strings; false with a pending
 * exception. */
bool utf8_array(JNIEnv *env, jobjectArray array, char ***out, jsize *n);
void free_strings(char **strings, jsize n);

/* A new byte[] holding a copy of `len` bytes at `data` (no bytes for
 * len 0); NULL with a pending exception when memory runs out or `len`
 * exceeds a Java array. */
jbyteArray bytes_of(JNIEnv *env, const uint8_t *data, size_t len);

/* ---- byte arrays in (shared.c) ---- */

/* Byte arrays held for one call into the library, which copies what it
 * keeps: a null array is none (NULL, R7), an empty one a non-NULL pointer of
 * length 0. The arrays are not copied: held_take pins each with
 * GetPrimitiveArrayCritical. Every length is read when the array is added,
 * before any is held, because between held_take and held_release the glue
 * calls no JNI function at all (JNI forbids one while a critical array is
 * held); so the glue makes its library call in between, which never blocks,
 * and converts or throws only after held_release. */
#define HELD_MAX 4

struct held {
    int n;
    jbyteArray array[HELD_MAX];
    jsize len[HELD_MAX];
    void *critical[HELD_MAX];
    const uint8_t *data[HELD_MAX];
};

/* Adds `array` (null for none), at most HELD_MAX per struct held; its index
 * in the held arrays. */
int held_add(JNIEnv *env, struct held *h, jbyteArray array);

/* Holds every added array: h->data[i] and h->len[i] are array i's bytes and
 * length (data NULL for a null array). False with an exception pending, none
 * held. */
bool held_take(JNIEnv *env, struct held *h);

/* Releases every held array, unchanged (JNI_ABORT). */
void held_release(JNIEnv *env, struct held *h);

#if defined(__GNUC__)
#pragma GCC visibility pop
#endif

#endif
