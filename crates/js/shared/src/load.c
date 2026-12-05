/*
 * The addon's library, opened at run time by path (lib/load.js decides
 * which): `load(path)` opens it through the loader stub generated from the
 * library's header (crates/weida-c-core/tools/dynload; LOADER_LOAD, e.g.
 * weida_dyn_load), which refuses a library that reports another version than
 * the addon was built for and names both. `VERSION` is that version
 * (LOADER_VERSION: build.sh compiles the workspace version in). Nothing else
 * of the addon may run before `load` succeeded: every library function is a
 * call through the stub's table. The stub opens one library per addon and
 * process; a later `load` (another napi_env: a worker thread) of the same file
 * succeeds and one of another file fails.
 */
#include "addon.h" /* the package's: LOADER_LOAD, LOADER_VERSION */

#include <stdlib.h>

static napi_value load(napi_env env, napi_callback_info info) {
    napi_value argv[1], undefined;
    size_t argc = 1, len = 0;
    napi_valuetype type;
    char err[1024];

    if (napi_get_cb_info(env, info, &argc, argv, NULL, NULL) != napi_ok)
        return throw_napi(env);
    if (argc < 1 || napi_typeof(env, argv[0], &type) != napi_ok || type != napi_string)
        return throw_type(env, "expected a path");
    if (napi_get_value_string_utf8(env, argv[0], NULL, 0, &len) != napi_ok)
        return throw_napi(env);
    char *path = malloc(len + 1);
    if (!path) {
        napi_throw_error(env, NULL, "out of memory");
        return NULL;
    }
    if (napi_get_value_string_utf8(env, argv[0], path, len + 1, &len) != napi_ok) {
        free(path);
        return throw_napi(env);
    }
    int rc = LOADER_LOAD(path, err, sizeof err);
    free(path);
    if (rc != 0) {
        napi_throw_error(env, NULL, err);
        return NULL;
    }
    if (napi_get_undefined(env, &undefined) != napi_ok)
        return throw_napi(env);
    return undefined;
}

bool loader_define(napi_env env, napi_value exports) {
    napi_value version;
    if (napi_create_string_utf8(env, LOADER_VERSION, NAPI_AUTO_LENGTH, &version) != napi_ok)
        return false;
    napi_property_descriptor props[] = {
        {"load", NULL, load, NULL, NULL, NULL, napi_enumerable, NULL},
        {"VERSION", NULL, NULL, NULL, NULL, version, napi_enumerable, NULL},
    };
    return napi_define_properties(env, exports, sizeof props / sizeof props[0], props) == napi_ok;
}
