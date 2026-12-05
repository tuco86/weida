/*
 * The machinery every addon shares beyond the waiter and the loader
 * (shared.h): the instance data and the exports every addon has, the handle
 * wrapper, the error object, and the conversions of values in and out.
 *
 * A C pointer travels as a type-tagged napi_external around `struct wh`;
 * its finalizer drops the pointer unless `drop()` or a consuming function
 * (R6) already cleared it. A cleared wrapper throws ECLOSED without calling
 * C. An error is an instance of the class the package registered with
 * setErrorClass, made by the package's make_error, which reads its library's
 * thread-local record (R9).
 */
#include "shared.h"

#include <stdlib.h>
#include <string.h>

/* ---- handles ---- */

struct wh {
    void *ptr;
    drop_fn drop;
};

static const napi_type_tag WH_TAG = {0x77656964612d6a73ULL, 0x68616e646c650001ULL};

static void finalize_wh(napi_env env, void *data, void *hint) {
    (void)env;
    (void)hint;
    struct wh *h = data;
    if (h->ptr)
        h->drop(h->ptr);
    free(h);
}

napi_value wrap(napi_env env, void *ptr, drop_fn drop) {
    struct wh *h = malloc(sizeof *h);
    napi_value v;
    if (!h) {
        drop(ptr);
        napi_throw_error(env, NULL, "out of memory");
        return NULL;
    }
    h->ptr = ptr;
    h->drop = drop;
    if (napi_create_external(env, h, finalize_wh, NULL, &v) != napi_ok) {
        drop(ptr);
        free(h);
        return throw_napi(env);
    }
    /* From here on the finalizer owns `h`. */
    if (napi_type_tag_object(env, v, &WH_TAG) != napi_ok)
        return throw_napi(env);
    return v;
}

/* The wrapper of a handle of the kind `drop` releases (any kind when
 * `drop` is NULL), or NULL with a TypeError thrown. */
static struct wh *unwrap(napi_env env, napi_value v, drop_fn drop) {
    napi_valuetype type;
    bool tagged = false;
    void *data = NULL;
    if (napi_typeof(env, v, &type) != napi_ok || type != napi_external ||
        napi_check_object_type_tag(env, v, &WH_TAG, &tagged) != napi_ok || !tagged ||
        napi_get_value_external(env, v, &data) != napi_ok) {
        throw_type(env, "not a weida handle");
        return NULL;
    }
    struct wh *h = data;
    if (drop && h->drop != drop) {
        throw_type(env, "a weida handle of another kind");
        return NULL;
    }
    return h;
}

void *live(napi_env env, napi_value v, drop_fn drop) {
    struct wh *h = unwrap(env, v, drop);
    if (!h)
        return NULL;
    if (!h->ptr) {
        throw_code(env, ABI_ECLOSED);
        return NULL;
    }
    return h->ptr;
}

void *take(napi_env env, napi_value v, drop_fn drop) {
    struct wh *h = unwrap(env, v, drop);
    if (!h)
        return NULL;
    void *p = h->ptr;
    h->ptr = NULL;
    if (!p)
        throw_code(env, ABI_ECLOSED);
    return p;
}

bool optional(napi_env env, napi_value v, drop_fn drop, void **out) {
    napi_valuetype type;
    if (napi_typeof(env, v, &type) != napi_ok) {
        throw_napi(env);
        return false;
    }
    if (type == napi_null || type == napi_undefined) {
        *out = NULL;
        return true;
    }
    *out = live(env, v, drop);
    return *out != NULL;
}

/* `drop(handle)`: releases a handle of any kind now; a cleared one is left
 * alone. */
static napi_value drop_(napi_env env, napi_callback_info info) {
    ARGS(1);
    struct wh *h = unwrap(env, argv[0], NULL);
    if (!h)
        return NULL;
    void *p = h->ptr;
    h->ptr = NULL;
    if (p)
        h->drop(p);
    return js_undefined(env);
}

/* ---- errors ---- */

napi_value throw_napi(napi_env env) {
    bool pending = false;
    napi_is_exception_pending(env, &pending);
    if (!pending) {
        const napi_extended_error_info *info = NULL;
        napi_get_last_error_info(env, &info);
        napi_throw_error(env, NULL,
                         info && info->error_message ? info->error_message : "Node-API call failed");
    }
    return NULL;
}

napi_value throw_type(napi_env env, const char *message) {
    napi_throw_type_error(env, NULL, message);
    return NULL;
}

napi_value throw_range(napi_env env, const char *message) {
    napi_throw_range_error(env, NULL, message);
    return NULL;
}

napi_value error_new(napi_env env, int code, const char *name, napi_value message,
                     const struct field *fields, size_t n) {
    napi_value v_code = js_string(env, name, NAPI_AUTO_LENGTH);
    napi_value v_errno = js_int64(env, code);
    if (!message || !v_code || !v_errno)
        return NULL;
    for (size_t i = 0; i < n; i++)
        if (!fields[i].value)
            return NULL;

    napi_value err = NULL, cls = NULL;
    struct addon *a = addon_of(env);
    if (a && a->error_class)
        napi_get_reference_value(env, a->error_class, &cls);
    if (cls) {
        if (napi_new_instance(env, cls, 1, &message, &err) != napi_ok)
            return throw_napi(env);
    } else if (napi_create_error(env, NULL, message, &err) != napi_ok) {
        return throw_napi(env);
    }
    if (!set(env, err, "code", v_code) || !set(env, err, "errno", v_errno))
        return NULL;
    for (size_t i = 0; i < n; i++)
        if (!set(env, err, fields[i].key, fields[i].value))
            return NULL;
    return err;
}

napi_value throw_rc(napi_env env, int rc) {
    napi_value err = make_error(env, -rc, true);
    if (err)
        napi_throw(env, err);
    return NULL;
}

napi_value throw_code(napi_env env, int code) {
    napi_value err = make_error(env, code, false);
    if (err)
        napi_throw(env, err);
    return NULL;
}

napi_value again(napi_env env) {
    napi_value v;
    if (napi_get_reference_value(env, addon_of(env)->again, &v) != napi_ok)
        return throw_napi(env);
    return v;
}

napi_value outcome(napi_env env, int rc, napi_value (*value)(napi_env, void *), void *out) {
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    return value ? value(env, out) : js_bool(env, true);
}

/* `error(code)`: the error of a status code (either sign) no call reported,
 * without a record; the JS layer rejects with it, as for ECLOSED. */
static napi_value error_(napi_env env, napi_callback_info info) {
    ARGS(1);
    int32_t code = 0;
    if (napi_get_value_int32(env, argv[0], &code) != napi_ok)
        return throw_type(env, "expected a number");
    return make_error(env, code < 0 ? -code : code, false);
}

/* `setErrorClass(cls)`: the class every error of this addon is made of. */
static napi_value set_error_class(napi_env env, napi_callback_info info) {
    ARGS(1);
    napi_valuetype type;
    struct addon *a = addon_of(env);
    if (napi_typeof(env, argv[0], &type) != napi_ok || type != napi_function)
        return throw_type(env, "expected a class");
    if (a->error_class)
        napi_delete_reference(env, a->error_class);
    a->error_class = NULL;
    if (napi_create_reference(env, argv[0], 1, &a->error_class) != napi_ok)
        return throw_napi(env);
    return js_undefined(env);
}

/* ---- values ---- */

napi_value js_null(napi_env env) {
    napi_value v;
    napi_get_null(env, &v);
    return v;
}

napi_value js_undefined(napi_env env) {
    napi_value v;
    napi_get_undefined(env, &v);
    return v;
}

napi_value js_bool(napi_env env, bool b) {
    napi_value v;
    napi_get_boolean(env, b, &v);
    return v;
}

napi_value js_string(napi_env env, const char *s, size_t len) {
    napi_value v;
    if (!s)
        return js_null(env);
    if (napi_create_string_utf8(env, s, len, &v) != napi_ok)
        return throw_napi(env);
    return v;
}

napi_value js_int64(napi_env env, int64_t n) {
    napi_value v;
    if (napi_create_int64(env, n, &v) != napi_ok)
        return throw_napi(env);
    return v;
}

napi_value optional_u64(napi_env env, int present, uint64_t n) {
    napi_value v;
    if (present != 1)
        return js_null(env);
    if (napi_create_bigint_uint64(env, n, &v) != napi_ok)
        return throw_napi(env);
    return v;
}

napi_value optional_u32(napi_env env, int present, uint32_t n) {
    return present == 1 ? js_int64(env, n) : js_null(env);
}

napi_value bytes_value(napi_env env, const uint8_t *data, size_t len) {
    napi_value ab, out;
    void *copy = NULL;
    if (napi_create_arraybuffer(env, len, &copy, &ab) != napi_ok ||
        napi_create_typedarray(env, napi_uint8_array, len, ab, 0, &out) != napi_ok)
        return throw_napi(env);
    if (len)
        memcpy(copy, data, len);
    return out;
}

napi_value optional_bytes(napi_env env, const uint8_t *data, size_t len) {
    return data ? bytes_value(env, data, len) : js_null(env);
}

napi_value u64_value(napi_env env, uint64_t n) {
    napi_value v;
    if (n <= 9007199254740991ULL)
        return js_int64(env, (int64_t)n);
    if (napi_create_bigint_uint64(env, n, &v) != napi_ok)
        return throw_napi(env);
    return v;
}

napi_value new_object(napi_env env) {
    napi_value obj;
    if (napi_create_object(env, &obj) != napi_ok)
        return throw_napi(env);
    return obj;
}

napi_value new_array(napi_env env, size_t n) {
    napi_value arr;
    if (napi_create_array_with_length(env, n, &arr) != napi_ok)
        return throw_napi(env);
    return arr;
}

bool push(napi_env env, napi_value arr, size_t i, napi_value v) {
    if (!v || napi_set_element(env, arr, (uint32_t)i, v) != napi_ok) {
        throw_napi(env);
        return false;
    }
    return true;
}

napi_value set(napi_env env, napi_value obj, const char *key, napi_value v) {
    if (!v || napi_set_named_property(env, obj, key, v) != napi_ok)
        return throw_napi(env);
    return obj;
}

char *get_string(napi_env env, napi_value v) {
    size_t len = 0;
    if (napi_get_value_string_utf8(env, v, NULL, 0, &len) != napi_ok) {
        throw_type(env, "expected a string");
        return NULL;
    }
    char *s = malloc(len + 1);
    if (!s) {
        napi_throw_error(env, NULL, "out of memory");
        return NULL;
    }
    napi_get_value_string_utf8(env, v, s, len + 1, &len);
    if (strlen(s) != len) {
        free(s);
        throw_code(env, ABI_EINVAL);
        return NULL;
    }
    return s;
}

bool get_optional_string(napi_env env, napi_value v, char **out) {
    napi_valuetype type;
    *out = NULL;
    if (napi_typeof(env, v, &type) != napi_ok) {
        throw_napi(env);
        return false;
    }
    if (type == napi_null || type == napi_undefined)
        return true;
    *out = get_string(env, v);
    return *out != NULL;
}

bool array_length(napi_env env, napi_value v, uint32_t *n, const char *what) {
    bool is = false;
    if (napi_is_array(env, v, &is) != napi_ok || !is) {
        throw_type(env, what);
        return false;
    }
    if (napi_get_array_length(env, v, n) != napi_ok) {
        throw_napi(env);
        return false;
    }
    return true;
}

/* What an empty Uint8Array points at: its backing store may be NULL, and
 * NULL with length 0 is R7's none, not an empty value. */
static const uint8_t empty[1];

bool get_bytes(napi_env env, napi_value v, const uint8_t **data, size_t *len) {
    bool is = false;
    napi_typedarray_type type;
    void *d = NULL;
    if (napi_is_typedarray(env, v, &is) != napi_ok || !is ||
        napi_get_typedarray_info(env, v, &type, len, &d, NULL, NULL) != napi_ok ||
        type != napi_uint8_array) {
        throw_type(env, "expected a Uint8Array");
        return false;
    }
    *data = d ? d : empty;
    return true;
}

bool get_u64(napi_env env, napi_value v, uint64_t max, uint64_t *out) {
    napi_valuetype type;
    if (napi_typeof(env, v, &type) != napi_ok) {
        throw_napi(env);
        return false;
    }
    if (type == napi_bigint) {
        bool lossless = false;
        napi_get_value_bigint_uint64(env, v, out, &lossless);
        if (!lossless || *out > max) {
            throw_range(env, "out of range");
            return false;
        }
        return true;
    }
    if (type != napi_number) {
        throw_type(env, "expected a number");
        return false;
    }
    double d = 0;
    napi_get_value_double(env, v, &d);
    if (!(d >= 0 && d <= 9007199254740991.0) || d != (double)(uint64_t)d || (uint64_t)d > max) {
        throw_range(env, "expected a non-negative integer in range");
        return false;
    }
    *out = (uint64_t)d;
    return true;
}

bool get_i64(napi_env env, napi_value v, int64_t *out) {
    napi_valuetype type;
    if (napi_typeof(env, v, &type) != napi_ok) {
        throw_napi(env);
        return false;
    }
    if (type == napi_bigint) {
        bool lossless = false;
        napi_get_value_bigint_int64(env, v, out, &lossless);
        if (!lossless) {
            throw_range(env, "out of range");
            return false;
        }
        return true;
    }
    if (type != napi_number) {
        throw_type(env, "expected a number");
        return false;
    }
    double d = 0;
    napi_get_value_double(env, v, &d);
    if (!(d >= -9007199254740991.0 && d <= 9007199254740991.0) || d != (double)(int64_t)d) {
        throw_range(env, "expected an integer in range");
        return false;
    }
    *out = (int64_t)d;
    return true;
}

bool get_i32(napi_env env, napi_value v, int32_t *out) {
    napi_valuetype type;
    double d = 0;
    if (napi_typeof(env, v, &type) != napi_ok) {
        throw_napi(env);
        return false;
    }
    if (type != napi_number) {
        throw_type(env, "expected a number");
        return false;
    }
    napi_get_value_double(env, v, &d);
    if (!(d >= INT32_MIN && d <= INT32_MAX) || d != (double)(int32_t)d) {
        throw_range(env, "expected a 32-bit integer");
        return false;
    }
    *out = (int32_t)d;
    return true;
}

bool get_flag(napi_env env, napi_value v, int *out) {
    bool b = false;
    if (napi_get_value_bool(env, v, &b) != napi_ok) {
        throw_type(env, "expected a boolean");
        return false;
    }
    *out = b;
    return true;
}

/* ---- the instance data and the module ---- */

struct addon *addon_of(napi_env env) {
    void *data = NULL;
    napi_get_instance_data(env, &data);
    return data;
}

void addon_release(struct addon *a) {
    if (--a->owners > 0)
        return;
    waiter_free(&a->waiter);
    free(a);
}

static void finalize_addon(napi_env env, void *data, void *hint) {
    (void)env;
    (void)hint;
    addon_release(data);
}

bool addon_init(napi_env env, napi_value exports) {
    struct addon *a = calloc(1, sizeof *a);
    napi_value again_obj;
    if (!a) {
        napi_throw_error(env, NULL, "out of memory");
        return false;
    }
    a->owners = 1;
    waiter_init(&a->waiter);
    if (napi_set_instance_data(env, a, finalize_addon, NULL) != napi_ok) {
        waiter_free(&a->waiter);
        free(a);
        throw_napi(env);
        return false;
    }
    /* From here on the instance data finalizer owns `a`. */
    if (napi_create_object(env, &again_obj) != napi_ok ||
        napi_object_freeze(env, again_obj) != napi_ok ||
        napi_create_reference(env, again_obj, 1, &a->again) != napi_ok) {
        throw_napi(env);
        return false;
    }
    napi_property_descriptor props[] = {
        {"AGAIN", NULL, NULL, NULL, NULL, again_obj, napi_enumerable, NULL},
        FN("error", error_),
        FN("setErrorClass", set_error_class),
        FN("drop", drop_),
        FN("watch", waiter_watch),
        FN("unwatch", waiter_unwatch),
    };
    if (napi_define_properties(env, exports, sizeof props / sizeof props[0], props) != napi_ok ||
        !loader_define(env, exports)) {
        throw_napi(env);
        return false;
    }
    return true;
}
