/*
 * The JNI library's C library, opened at run time (weida-jvm-core's Loader
 * decides which): `load(path)` opens it through the loader stub generated
 * from the library's header (crates/weida-c-core/tools/dynload; LOADER_LOAD,
 * e.g. weida_dyn_load), which refuses a library that reports another version
 * than the JNI library was built for and names both. `expectedVersion()` is
 * that version (LOADER_VERSION: the build compiles the workspace version in).
 * Nothing else of the library may run before `load` succeeded: every library
 * function is a call through the stub's table. The stub opens one library per
 * JNI library and process; a later `load` of the same file succeeds and one
 * of another file fails.
 */
#include "glue.h"

#include <stdlib.h>

static void throw_link_error(JNIEnv *env, const char *message) {
    jclass error = (*env)->FindClass(env, "java/lang/UnsatisfiedLinkError");
    if (error)
        (*env)->ThrowNew(env, error, message);
}

NATIVE(void, load)(SELF, jstring path) {
    char *p;
    if (!utf8_of(env, path, &p))
        return;
    if (!p) {
        throw_link_error(env, "no library path");
        return;
    }
    char err[1024];
    int rc = LOADER_LOAD(p, err, sizeof err);
    free(p);
    if (rc != 0)
        throw_link_error(env, err);
}

NATIVE(jstring, expectedVersion)(SELF) {
    return cstring(env, LOADER_VERSION);
}
