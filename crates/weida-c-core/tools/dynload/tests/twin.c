/*
 * A glue library of the one-instance test (twins.c): a shared object with
 * its own copy of a loader stub, built once per file by test.sh (test.ps1)
 * with the stub header force-included and DYN_PREFIX naming the library
 * (weida, weida_mqtt). It exports what twins.c compares.
 */
#include <stddef.h>

#ifdef _WIN32
#define TWIN_EXPORT __declspec(dllexport)
#else
#define TWIN_EXPORT
#endif

#define DYN_CAT_(a, b) a##b
#define DYN_CAT(a, b) DYN_CAT_(a, b)

typedef void (*twin_function_t)(void);

/* <prefix>_dyn_load in this object's own stub. */
TWIN_EXPORT int twin_open(const char *path, char *err, size_t errlen) {
    return DYN_CAT(DYN_PREFIX, _dyn_load)(path, err, errlen);
}

/* The loaded library's version string: a static of the library, so its
 * address tells one instance from another. */
TWIN_EXPORT const char *twin_version(void) {
    return DYN_CAT(DYN_PREFIX, _version)();
}

/* The loaded library's <prefix>_version, whose image twins.c looks up. */
TWIN_EXPORT twin_function_t twin_function(void) {
    return (twin_function_t)DYN_CAT(DYN_PREFIX, _version);
}

/* This object's table. */
TWIN_EXPORT const void *twin_table(void) {
    return &DYN_CAT(DYN_PREFIX, _dyn);
}
