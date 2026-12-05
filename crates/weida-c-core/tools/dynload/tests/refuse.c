/*
 * What weida_dyn_load refuses, with weida's stub built for the version
 * "0.0.0-refused": a missing file, a library that lacks a function of
 * weida.h, a library of another version, a NULL path. Each fails with -1, a
 * message that names the cause, and the table left empty.
 *
 * Usage: refuse <libweida> <libweida_mqtt> <libweida's version> <missing path>
 * Built and run by test.sh (test.ps1) with weida_dyn.h force-included.
 */
#include <stdio.h>
#include <string.h>

static int failures;

static void expect(int ok, const char *what, const char *err) {
    if (!ok) {
        fprintf(stderr, "dyn refuse: %s (err: %s)\n", what, err);
        failures++;
    }
}

int main(int argc, char **argv) {
    char err[512];
    char small[8];

    if (argc != 5) {
        fprintf(stderr, "usage: %s <libweida> <libweida_mqtt> <version> <missing>\n", argv[0]);
        return 2;
    }

    expect(weida_dyn_load(argv[4], err, sizeof err) == -1, "a missing file loads", err);
    expect(strstr(err, argv[4]) != NULL, "the missing file's message names no path", err);

    /* libweida_mqtt exports weida_mqtt_version, not weida.h's first
     * function. */
    expect(weida_dyn_load(argv[2], err, sizeof err) == -1, "libweida_mqtt loads as weida", err);
    expect(strstr(err, "has no function weida_version") != NULL,
           "the message names no missing function", err);

    expect(weida_dyn_load(argv[1], err, sizeof err) == -1, "a library of another version loads",
           err);
    expect(strstr(err, argv[3]) != NULL && strstr(err, "0.0.0-refused") != NULL,
           "the message does not name both versions", err);

    expect(weida_dyn_load(NULL, err, sizeof err) == -1, "a NULL path loads", err);
    expect(err[0] != '\0', "a NULL path has no message", err);

    /* A short buffer gets the start of the message; none gets nothing. */
    expect(weida_dyn_load(argv[1], small, sizeof small) == -1, "a refused library loads", small);
    expect(strlen(small) == sizeof small - 1, "the message is not cut to the buffer", small);
    expect(weida_dyn_load(argv[1], NULL, 0) == -1, "a refused library loads without a buffer",
           "");

    expect(weida_dyn_version() == NULL, "a version is loaded after refusals", "");

    if (failures)
        return 1;
    printf("dyn refuse: ok\n");
    return 0;
}
