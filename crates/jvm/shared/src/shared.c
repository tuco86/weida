/*
 * The machinery every JNI library shares beyond the waiter and the loader
 * (shared.h): JNI_OnLoad, the natives drop and fd over the generated kind
 * tables, the error helpers over the package's throw_error, the conversions
 * of values in and out, and the byte arrays held for one call.
 */
#include "glue.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

JNIEXPORT jint JNICALL JNI_OnLoad(JavaVM *vm, void *reserved UNUSED) {
    JNIEnv *env;
    if ((*vm)->GetEnv(vm, (void **)&env, JNI_VERSION_1_6) != JNI_OK)
        return JNI_ERR;
    return glue_init(env) ? JNI_VERSION_1_6 : JNI_ERR;
}

/* ---- every handle kind: release and readiness ---- */

NATIVE(void, drop)(SELF, jint kind, jlong handle) {
    kind_drop(kind, handle);
}

NATIVE(jlong, fd)(SELF, jint kind, jlong handle) {
    int rc = 0;
    int64_t fd = -1;
    if (!kind_fd(kind, handle, &rc, &fd)) {
        throw_code(env, ABI_EINVAL, "this handle has no readiness descriptor");
        return -1;
    }
    if (!check(env, rc))
        return -1;
    return (jlong)fd;
}

/* ---- errors ---- */

bool check(JNIEnv *env, int rc) {
    if (rc >= 0)
        return true;
    throw_error(env, -rc, true, NULL);
    return false;
}

bool settled(JNIEnv *env, int rc) {
    if (rc == -ABI_EAGAIN)
        return false;
    return check(env, rc);
}

void throw_code(JNIEnv *env, int code, const char *message) {
    throw_error(env, code, false, message);
}

void throw_oom(JNIEnv *env) {
    if ((*env)->ExceptionCheck(env))
        return;
    jclass oom = (*env)->FindClass(env, "java/lang/OutOfMemoryError");
    if (oom)
        (*env)->ThrowNew(env, oom, "weida: out of native memory");
}

void throw_os(JNIEnv *env, const char *what) {
    char message[160];
    snprintf(message, sizeof message, "%s: %s", what, strerror(errno));
    throw_code(env, WAITER_EIO, message);
}

/* ---- values ---- */

jstring string_of(JNIEnv *env, const char *text, size_t len) {
    if (!text)
        return NULL;
    if (len > INT32_MAX) {
        throw_oom(env);
        return NULL;
    }
    /* Every byte yields at most one UTF-16 unit. The first unit is set so
     * that GCC sees an initialized buffer for an empty string too. */
    jchar stack[256];
    stack[0] = 0;
    jchar *buf = stack;
    if (len > sizeof stack / sizeof *stack) {
        buf = malloc(len * sizeof *buf);
        if (!buf) {
            throw_oom(env);
            return NULL;
        }
    }
    const unsigned char *s = (const unsigned char *)text;
    size_t n = 0, i = 0;
    while (i < len) {
        unsigned char c = s[i];
        uint32_t cp;
        size_t need;
        if (c < 0x80) {
            buf[n++] = c;
            i++;
            continue;
        } else if ((c & 0xE0) == 0xC0) {
            cp = c & 0x1F;
            need = 1;
        } else if ((c & 0xF0) == 0xE0) {
            cp = c & 0x0F;
            need = 2;
        } else if ((c & 0xF8) == 0xF0) {
            cp = c & 0x07;
            need = 3;
        } else {
            buf[n++] = 0xFFFD;
            i++;
            continue;
        }
        size_t j = 1;
        for (; j <= need && i + j < len && (s[i + j] & 0xC0) == 0x80; j++)
            cp = (cp << 6) | (s[i + j] & 0x3F);
        i += j;
        bool overlong = (need == 1 && cp < 0x80) || (need == 2 && cp < 0x800) ||
                        (need == 3 && cp < 0x10000);
        if (j <= need || overlong || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) {
            buf[n++] = 0xFFFD;
        } else if (cp >= 0x10000) {
            cp -= 0x10000;
            buf[n++] = (jchar)(0xD800 | (cp >> 10));
            buf[n++] = (jchar)(0xDC00 | (cp & 0x3FF));
        } else {
            buf[n++] = (jchar)cp;
        }
    }
    jstring out = (*env)->NewString(env, buf, (jsize)n);
    if (buf != stack)
        free(buf);
    return out;
}

jstring cstring(JNIEnv *env, const char *text) {
    return text ? string_of(env, text, strlen(text)) : NULL;
}

bool utf8_of(JNIEnv *env, jstring str, char **out) {
    *out = NULL;
    if (!str)
        return true;
    jsize n = (*env)->GetStringLength(env, str);
    const jchar *chars = (*env)->GetStringChars(env, str, NULL);
    if (!chars)
        return false;
    /* A UTF-16 unit takes at most 3 bytes; a pair of them 4. */
    char *buf = malloc((size_t)n * 3 + 1);
    if (!buf) {
        (*env)->ReleaseStringChars(env, str, chars);
        throw_oom(env);
        return false;
    }
    size_t len = 0;
    for (jsize i = 0; i < n; i++) {
        uint32_t cp = chars[i];
        if (cp == 0) {
            (*env)->ReleaseStringChars(env, str, chars);
            free(buf);
            throw_code(env, ABI_EINVAL, "a string passed to weida holds a NUL character");
            return false;
        }
        if (cp >= 0xD800 && cp <= 0xDBFF && i + 1 < n && chars[i + 1] >= 0xDC00 &&
            chars[i + 1] <= 0xDFFF) {
            cp = 0x10000 + ((cp - 0xD800) << 10) + (chars[i + 1] - 0xDC00);
            i++;
        } else if (cp >= 0xD800 && cp <= 0xDFFF) {
            cp = 0xFFFD;
        }
        if (cp < 0x80) {
            buf[len++] = (char)cp;
        } else if (cp < 0x800) {
            buf[len++] = (char)(0xC0 | (cp >> 6));
            buf[len++] = (char)(0x80 | (cp & 0x3F));
        } else if (cp < 0x10000) {
            buf[len++] = (char)(0xE0 | (cp >> 12));
            buf[len++] = (char)(0x80 | ((cp >> 6) & 0x3F));
            buf[len++] = (char)(0x80 | (cp & 0x3F));
        } else {
            buf[len++] = (char)(0xF0 | (cp >> 18));
            buf[len++] = (char)(0x80 | ((cp >> 12) & 0x3F));
            buf[len++] = (char)(0x80 | ((cp >> 6) & 0x3F));
            buf[len++] = (char)(0x80 | (cp & 0x3F));
        }
    }
    buf[len] = '\0';
    (*env)->ReleaseStringChars(env, str, chars);
    *out = buf;
    return true;
}

void free_strings(char **strings, jsize n) {
    if (!strings)
        return;
    for (jsize i = 0; i < n; i++)
        free(strings[i]);
    free(strings);
}

bool utf8_array(JNIEnv *env, jobjectArray array, char ***out, jsize *n) {
    *out = NULL;
    *n = 0;
    jsize count = (*env)->GetArrayLength(env, array);
    char **strings = calloc(count ? (size_t)count : 1, sizeof *strings);
    if (!strings) {
        throw_oom(env);
        return false;
    }
    for (jsize i = 0; i < count; i++) {
        jstring str = (jstring)(*env)->GetObjectArrayElement(env, array, i);
        if (!str && (*env)->ExceptionCheck(env)) {
            free_strings(strings, i);
            return false;
        }
        bool ok = utf8_of(env, str, &strings[i]);
        if (str)
            (*env)->DeleteLocalRef(env, str);
        if (!ok) {
            free_strings(strings, i);
            return false;
        }
    }
    *out = strings;
    *n = count;
    return true;
}

jbyteArray bytes_of(JNIEnv *env, const uint8_t *data, size_t len) {
    if (len > INT32_MAX) {
        throw_oom(env);
        return NULL;
    }
    jbyteArray out = (*env)->NewByteArray(env, (jsize)len);
    if (!out) {
        throw_oom(env);
        return NULL;
    }
    if (len)
        (*env)->SetByteArrayRegion(env, out, 0, (jsize)len, (const jbyte *)data);
    return out;
}

/* ---- byte arrays in ---- */

static const uint8_t EMPTY[1];

/* Adds `array` (null for none); its index in the held arrays. */
int held_add(JNIEnv *env, struct held *h, jbyteArray array) {
    int i = h->n++;
    h->array[i] = array;
    h->len[i] = array ? (*env)->GetArrayLength(env, array) : 0;
    h->critical[i] = NULL;
    h->data[i] = NULL;
    return i;
}

void held_release(JNIEnv *env, struct held *h) {
    for (int i = h->n - 1; i >= 0; i--) {
        if (h->critical[i]) {
            (*env)->ReleasePrimitiveArrayCritical(env, h->array[i], h->critical[i], JNI_ABORT);
            h->critical[i] = NULL;
        }
    }
}

/* Holds every added array; false with an exception pending, none held. */
bool held_take(JNIEnv *env, struct held *h) {
    for (int i = 0; i < h->n; i++) {
        if (!h->array[i])
            continue;
        if (h->len[i] == 0) {
            h->data[i] = EMPTY;
            continue;
        }
        h->critical[i] = (*env)->GetPrimitiveArrayCritical(env, h->array[i], NULL);
        if (!h->critical[i]) {
            held_release(env, h);
            throw_oom(env);
            return false;
        }
        h->data[i] = (const uint8_t *)h->critical[i];
    }
    return true;
}
