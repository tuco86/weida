/*
 * Runs a library's C smoke through its loader stub, in a program that does
 * not link the library: argv[1] is the library's path, argv[2] the version
 * it must report, the rest the smoke's own arguments.
 *
 * test.sh (test.ps1) compiles the crate's tests/c/smoke.c unchanged, with
 * the stub header force-included and its main renamed (-Dmain=dyn_smoke_main),
 * together with this file, built with the same flags: DYN_PREFIX names the
 * library (weida, weida_mqtt, ...), DYN_SMOKE_ARGV says the smoke's main
 * takes arguments. A function the stub did not redirect would fail the link.
 */
#undef main

#include <stdio.h>
#include <string.h>

#define DYN_CAT_(a, b) a##b
#define DYN_CAT(a, b) DYN_CAT_(a, b)
#define DYN_STR_(a) #a
#define DYN_STR(a) DYN_STR_(a)

#ifdef DYN_SMOKE_ARGV
int dyn_smoke_main(int argc, char **argv);
#else
int dyn_smoke_main(void);
#endif

int main(int argc, char **argv) {
    char err[512];
    const char *loaded;
    const char *reported;

    if (argc < 3) {
        fprintf(stderr, "usage: %s <library> <version> [smoke arguments]\n", argv[0]);
        return 2;
    }
    if (DYN_CAT(DYN_PREFIX, _dyn_load)(argv[1], err, sizeof err) != 0) {
        fprintf(stderr, "dyn smoke: %s\n", err);
        return 1;
    }
    loaded = DYN_CAT(DYN_PREFIX, _dyn_version)();
    /* Through the table, as every call of the smoke. */
    reported = DYN_CAT(DYN_PREFIX, _version)();
    if (!loaded || strcmp(loaded, argv[2]) != 0 || strcmp(reported, argv[2]) != 0) {
        fprintf(stderr, "dyn smoke: %s reports %s (stub: %s), expected %s\n", argv[1], reported,
                loaded ? loaded : "(none)", argv[2]);
        return 1;
    }
    printf("dyn smoke: %s %s from %s\n", DYN_STR(DYN_PREFIX), loaded, argv[1]);
    fflush(stdout);
#ifdef DYN_SMOKE_ARGV
    argv[2] = argv[0];
    return dyn_smoke_main(argc - 2, argv + 2);
#else
    return dyn_smoke_main();
#endif
}
