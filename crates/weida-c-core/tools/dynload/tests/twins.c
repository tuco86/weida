/*
 * One instance per file: four glue libraries (twin.c), each with its own
 * copy of a loader stub, load libweida_full by path in one process.
 *
 *   a, b  weida's stub, the same path: one instance (the version string, a
 *         static of the library, has one address), two tables
 *   c     weida_mqtt's stub, the same path: the same instance as a and b,
 *         the way the glue of weida and of weida_mqtt share libweida_full
 *   d     weida's stub, a copy of the file at another path: another instance
 *
 * and a stub that holds one library refuses another. The twins are opened
 * with RTLD_GLOBAL, so a stub symbol that leaked out of its object would
 * bind b to a's table and fail the test.
 *
 * Usage: twins <twin a> <twin b> <twin c> <twin d> <libweida_full>
 *              <copy of libweida_full> <libweida>
 * Built and run by test.sh (test.ps1).
 */
#ifndef _WIN32
#define _GNU_SOURCE /* dladdr */
#endif

#include <stddef.h>
#include <stdio.h>
#include <string.h>

#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#else
#include <dlfcn.h>
#endif

typedef void (*twin_function_t)(void);

typedef struct {
    const char *path;
    int (*open)(const char *path, char *err, size_t errlen);
    const char *(*version)(void);
    twin_function_t (*function)(void);
    const void *(*table)(void);
} twin;

static int failures;

static void expect(int ok, const char *what) {
    if (!ok) {
        fprintf(stderr, "dyn twins: %s\n", what);
        failures++;
    }
}

#ifdef _WIN32
typedef HMODULE library;

static library open_twin(const char *path) {
    return LoadLibraryA(path);
}

static int resolve(library lib, const char *name, void *slot) {
    FARPROC f = GetProcAddress(lib, name);
    if (!f)
        return 0;
    memcpy(slot, &f, sizeof f);
    return 1;
}
#else
typedef void *library;

static library open_twin(const char *path) {
    return dlopen(path, RTLD_NOW | RTLD_GLOBAL);
}

static int resolve(library lib, const char *name, void *slot) {
    void *f = dlsym(lib, name);
    if (!f)
        return 0;
    memcpy(slot, &f, sizeof f);
    return 1;
}
#endif

static int load_twin(twin *t, const char *path) {
    library lib = open_twin(path);
    t->path = path;
    if (!lib) {
        fprintf(stderr, "dyn twins: cannot load %s\n", path);
        return 0;
    }
    if (!resolve(lib, "twin_open", &t->open) || !resolve(lib, "twin_version", &t->version) ||
        !resolve(lib, "twin_function", &t->function) || !resolve(lib, "twin_table", &t->table)) {
        fprintf(stderr, "dyn twins: %s lacks a twin_ function\n", path);
        return 0;
    }
    return 1;
}

/* The base address of the image that holds `f`. */
static const void *image_of(twin_function_t f) {
    void *address;
    memcpy(&address, &f, sizeof address);
#ifdef _WIN32
    {
        HMODULE module = NULL;
        if (!GetModuleHandleExW(GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS |
                                    GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
                                (LPCWSTR)address, &module))
            return NULL;
        return (const void *)module;
    }
#else
    {
        Dl_info info;
        if (!dladdr(address, &info))
            return NULL;
        return info.dli_fbase;
    }
#endif
}

static int open_in(twin *t, const char *library_path) {
    char err[512];
    if (t->open(library_path, err, sizeof err) != 0) {
        fprintf(stderr, "dyn twins: %s cannot open %s: %s\n", t->path, library_path, err);
        return 0;
    }
    return 1;
}

int main(int argc, char **argv) {
    twin a, b, c, d;
    const void *image_a, *image_b, *image_c, *image_d;
    char err[512];

    if (argc != 8) {
        fprintf(stderr,
                "usage: %s <twin a> <twin b> <twin c> <twin d> <libweida_full> <copy> <libweida>\n",
                argv[0]);
        return 2;
    }
    if (!load_twin(&a, argv[1]) || !load_twin(&b, argv[2]) || !load_twin(&c, argv[3]) ||
        !load_twin(&d, argv[4]))
        return 1;
    if (!open_in(&a, argv[5]) || !open_in(&b, argv[5]) || !open_in(&c, argv[5]) ||
        !open_in(&d, argv[6]))
        return 1;

    image_a = image_of(a.function());
    image_b = image_of(b.function());
    image_c = image_of(c.function());
    image_d = image_of(d.function());
    printf("dyn twins: libweida_full at %p for a, %p for b, %p for c, its copy at %p for d\n",
           (void *)image_a, (void *)image_b, (void *)image_c, (void *)image_d);

    expect(a.table() != b.table(), "a and b share one table");
    expect(image_a != NULL && image_b != NULL && image_c != NULL && image_d != NULL,
           "an image was not found");
    expect(a.version() == b.version(), "a and b reach two version strings");
    expect(image_a == image_b, "a and b reach two images of one path");
    expect(image_a == image_c, "the weida and weida_mqtt stubs reach two images of one path");
    expect(image_d != image_a, "a copy at another path is the same image");
    expect(d.version() != a.version(), "a copy at another path has the same version string");

    expect(a.open(argv[5], err, sizeof err) == 0, "a cannot open its library again");
    expect(a.open(argv[7], err, sizeof err) == -1, "a holding libweida_full opens libweida");
    expect(strstr(err, "is not the library this stub already loaded") != NULL,
           "the refusal of a second library says another message");
    expect(a.version() == b.version(), "a refusal changed a's table");

    if (failures)
        return 1;
    printf("dyn twins: ok\n");
    return 0;
}
