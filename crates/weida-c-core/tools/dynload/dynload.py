#!/usr/bin/env python3
"""The loader stub of a weida C library, generated from its cbindgen header.

Usage: dynload.py [--verify] <header> <stub header> <stub source>

From `include/<lib>.h` it writes `include/<lib>_dyn.h` and `src/<lib>_dyn.c`:

- `<lib>_dyn_table`, one function pointer per function of the header, in its
  order, and the table `<lib>_dyn`;
- `<lib>_dyn_load(path, err, errlen)`, which opens a library by path at run
  time (`dlopen`/`dlsym`, `LoadLibraryExW`/`GetProcAddress` with the UTF-8 path
  converted), resolves every function into the table, and refuses a library
  that lacks one (naming the first) or whose `<lib>_version()` differs from
  `<LIB>_DYN_EXPECTED_VERSION`, a string the glue's build defines (decision
  0049 §4.2 rule 6);
- `<lib>_dyn_version()`, the loaded library's `<lib>_version()`;
- one macro per function that turns a call into a call through the table, so
  glue written against `<lib>.h` compiles unchanged when it includes
  `<lib>_dyn.h` instead. Constants and types stay the original header's.

With `--verify` it writes nothing and fails when either file is not what it
would write. Each C crate's `header.sh` runs it after cbindgen.

Why the expected version is a definition of the glue's build and not a string
written here: a version commit touches only `Cargo.toml` and the lockfiles
(AGENTS.md, "Version cycle"), as the packages derive their version at build
time; a version baked into seven generated files would make `header.sh
--verify` fail on every release commit that forgot to regenerate them.

Why two packages share `libweida_full` (the loader rule): the platform loader
keeps one instance per file and counts references. `dlopen` of a file already
loaded and `LoadLibraryExW` of a module already loaded return the instance
there is, whichever shared object asks, so the glue of `weida` and the glue
of `weida_mqtt`, each with its own stub, that open the same path of
`libweida_full` call into one library, with one copy of each static.
A copy of the file at another path is another instance. test.sh (test.ps1 on
Windows) proves both with four glue libraries in one process. The stub's own
symbols are hidden, so each glue library keeps its own table.

docs/c/implementing.md, "Loading a library at run time", has the rest.
Standard library only; Python 3.8 or later.
"""

import os
import re
import sys
from string import Template
from typing import List, NamedTuple, NoReturn, Tuple

GENERATOR = "crates/weida-c-core/tools/dynload/dynload.py"
WIDTH = 100


class Function(NamedTuple):
    ret: str
    name: str
    params: str


def fail(message: str) -> NoReturn:
    sys.stderr.write("dynload.py: " + message + "\n")
    sys.exit(1)


DECLARATION = re.compile(
    r"^(?P<ret>[A-Za-z_][\w\s*]*?)\s*\b(?P<name>[A-Za-z_]\w*)\s*\((?P<params>[^()]*)\)$",
    re.S,
)


def functions(path: str, text: str, lib: str) -> List[Function]:
    """The prototypes of the header's `extern "C"` block, which is all
    cbindgen puts there. Anything else in the block (a directive, a variable,
    a function pointer parameter) is refused rather than guessed at."""
    opening = 'extern "C" {\n#endif // __cplusplus\n'
    closing = '#ifdef __cplusplus\n}  // extern "C"'
    start = text.find(opening)
    end = text.rfind(closing)
    if start < 0 or end < start:
        fail(f'{path}: no extern "C" block as cbindgen writes it')
    body = text[start + len(opening) : end]
    body = re.sub(r"/\*.*?\*/", " ", body, flags=re.S)
    body = re.sub(r"//[^\n]*", " ", body)
    if "#" in body:
        fail(f"{path}: a preprocessor directive inside the function block")
    found = []
    for raw in body.split(";"):
        decl = " ".join(raw.split())
        if not decl:
            continue
        m = DECLARATION.match(decl)
        if not m:
            fail(f"{path}: not a plain function prototype: {decl}")
        f = Function(m["ret"].strip(), m["name"], m["params"].strip())
        if not f.name.startswith(lib + "_"):
            fail(f"{path}: {f.name} lacks the prefix {lib}_ (decision 0049 §4.2 rule 1)")
        if f.name.startswith(lib + "_dyn"):
            fail(f"{path}: {f.name} is in the stub's own namespace {lib}_dyn")
        found.append(f)
    version = lib + "_version"
    if Function("const char *", version, "void") not in found:
        fail(f"{path}: no `const char *{version}(void)` (decision 0049 §4.2 rule 6)")
    return found


def pointer(ret: str, declarator: str) -> str:
    """`ret declarator` with cbindgen's spacing: `const char *(*f)`."""
    return ret + declarator if ret.endswith("*") else ret + " " + declarator


def member(f: Function) -> str:
    head = "    " + pointer(f.ret, f"(*{f.name})") + "("
    line = head + f.params + ");"
    if len(line) <= WIDTH:
        return line
    pad = ",\n" + " " * len(head)
    return head + pad.join(p.strip() for p in f.params.split(",")) + ");"


HEADER = Template(
    """\
/*
 * ${lib}_dyn.h: the functions of ${header} through a table that
 * ${lib}_dyn_load fills at run time from a library opened by path
 * (lib${lib}, or libweida_full, which exports the same functions).
 *
 * Generated by ${generator} from
 * ${header}; do not edit. Include it in place of ${header}: every
 * function of ${header} is a macro for its entry in ${lib}_dyn, so code
 * written against ${header} compiles unchanged. Constants and types are
 * ${header}'s. Compile src/${lib}_dyn.c into the program once, with
 * ${LIB}_DYN_EXPECTED_VERSION defined. docs/c/implementing.md, "Loading a
 * library at run time".
 */

#ifndef ${LIB}_DYN_H
#define ${LIB}_DYN_H

#include "${header}"

#ifdef __cplusplus
extern "C" {
#endif

/* The stub's symbols stay inside the program or shared object that compiles
 * src/${lib}_dyn.c, so two glue libraries in one process each keep their own
 * table. A glue made of several shared objects that share one table defines
 * ${LIB}_DYN_LOCAL (empty, or as its export attribute) before the include. */
#ifndef ${LIB}_DYN_LOCAL
#if defined(__GNUC__) && !defined(_WIN32) && !defined(__CYGWIN__)
#define ${LIB}_DYN_LOCAL __attribute__((visibility("hidden")))
#else
#define ${LIB}_DYN_LOCAL
#endif
#endif

/* One pointer per function of ${header}, in its order; ${header} documents
 * each. All NULL until ${lib}_dyn_load succeeds. */
typedef struct {
${members}
} ${lib}_dyn_table;

/* The table the macros below call through. */
${LIB}_DYN_LOCAL extern ${lib}_dyn_table ${lib}_dyn;

/*
 * Opens the library at `path` (UTF-8) and fills ${lib}_dyn from it: 0 on
 * success. -1 when the file does not load, lacks a function of ${header}, or
 * reports a ${lib}_version() other than ${LIB}_DYN_EXPECTED_VERSION; `err`
 * then holds why (the first missing function, or both versions), cut to
 * `errlen` bytes with its NUL, and nothing else changed. `err` may be NULL
 * with `errlen` 0.
 *
 * Once a library is loaded, a call that opens the same one returns 0 (the
 * platform loader keeps one instance per file) and a call that opens another
 * returns -1. The library stays loaded for the life of the process. Safe to
 * call from several threads; the table is filled before the first call
 * returns 0.
 */
${LIB}_DYN_LOCAL int ${lib}_dyn_load(const char *path, char *err, size_t errlen);

/* The loaded library's ${lib}_version(), NULL before ${lib}_dyn_load
 * succeeded. */
${LIB}_DYN_LOCAL const char *${lib}_dyn_version(void);

#ifdef __cplusplus
}  // extern "C"
#endif

/* Every function name a call through the table. src/${lib}_dyn.c defines
 * ${LIB}_DYN_NO_REDIRECT, because it names the table's entries. */
#ifndef ${LIB}_DYN_NO_REDIRECT
${macros}
#endif

#endif  /* ${LIB}_DYN_H */
"""
)

SOURCE = Template(
    """\
/*
 * ${lib}_dyn.c: the loader of ${lib}_dyn.h.
 *
 * Generated by ${generator} from
 * ${header}; do not edit. Plain C99 over the platform loader: dlopen and
 * dlsym (link -ldl where glibc is older than 2.34), LoadLibraryExW and
 * GetProcAddress on Windows. Compile it with ${LIB}_DYN_EXPECTED_VERSION
 * defined to the version the loaded library must report, as a string
 * literal: the version of the package the program ships in, e.g.
 * -D${LIB}_DYN_EXPECTED_VERSION='"0.1.0"'.
 */

#if !defined(_WIN32) && !defined(_POSIX_C_SOURCE) && !defined(_XOPEN_SOURCE) && \\
    !defined(_GNU_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#define ${LIB}_DYN_NO_REDIRECT
#include "${lib}_dyn.h"

#include <stdarg.h>
#include <stddef.h>
#include <stdio.h>
#include <string.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#include <stdlib.h>
#else
#include <dlfcn.h>
#include <sched.h>
#endif

#ifndef ${LIB}_DYN_EXPECTED_VERSION
#error "define ${LIB}_DYN_EXPECTED_VERSION to the version lib${lib} must report, as a string literal"
#endif

/* A function's address is copied into its entry byte for byte, which needs
 * the loader's result as wide as a function pointer: true on every platform
 * weida builds for. */
typedef char ${lib}_dyn_width_check_[sizeof(void *) == sizeof(void (*)(void)) ? 1 : -1];

${LIB}_DYN_LOCAL ${lib}_dyn_table ${lib}_dyn;

/* Each function's name and its entry in the table, in ${header}'s order. */
static const struct {
    const char *name;
    size_t offset;
} ${lib}_dyn_entries_[] = {
${entries}
};

#if defined(__GNUC__)
__attribute__((format(printf, 3, 4)))
#endif
static void ${lib}_dyn_say_(char *err, size_t errlen, const char *format, ...) {
    va_list args;
    if (!err || errlen == 0)
        return;
    va_start(args, format);
    vsnprintf(err, errlen, format, args);
    va_end(args);
}

#ifdef _WIN32

typedef HMODULE ${lib}_dyn_library_;

static volatile LONG ${lib}_dyn_busy_;

static void ${lib}_dyn_lock_(void) {
    while (InterlockedExchange(&${lib}_dyn_busy_, 1) != 0)
        Sleep(0);
}

static void ${lib}_dyn_unlock_(void) {
    InterlockedExchange(&${lib}_dyn_busy_, 0);
}

/* Fails naming `path` and the system's text for the error `code`, in UTF-8. */
static void ${lib}_dyn_os_error_(char *err, size_t errlen, const char *path, DWORD code) {
    WCHAR text[512];
    char utf8[1024];
    int n = (int)FormatMessageW(FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS, NULL,
                                code, 0, text, 512, NULL);
    while (n > 0 && (text[n - 1] == L'\\r' || text[n - 1] == L'\\n' || text[n - 1] == L' '))
        n--;
    n = n > 0 ? WideCharToMultiByte(CP_UTF8, 0, text, n, utf8, (int)sizeof utf8 - 1, NULL, NULL)
              : 0;
    utf8[n > 0 ? n : 0] = '\\0';
    ${lib}_dyn_say_(err, errlen, "${lib}_dyn_load: cannot load %s: %s (error %lu)", path,
        utf8, (unsigned long)code);
}

/* `path` as a full UTF-16 path, which LOAD_WITH_ALTERED_SEARCH_PATH needs;
 * NULL with `*code` set when it is not valid UTF-8 (0) or the system fails.
 * The caller frees it. */
static WCHAR *${lib}_dyn_wide_(const char *path, DWORD *code) {
    WCHAR *wide, *full = NULL;
    DWORD n;
    int w = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, path, -1, NULL, 0);
    *code = 0;
    if (w <= 0)
        return NULL;
    wide = (WCHAR *)malloc((size_t)w * sizeof *wide);
    if (!wide) {
        *code = ERROR_NOT_ENOUGH_MEMORY;
        return NULL;
    }
    MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, path, -1, wide, w);
    n = GetFullPathNameW(wide, 0, NULL, NULL);
    if (n == 0)
        *code = GetLastError();
    else if ((full = (WCHAR *)malloc((size_t)n * sizeof *full)) == NULL)
        *code = ERROR_NOT_ENOUGH_MEMORY;
    else if (GetFullPathNameW(wide, n, full, NULL) == 0) {
        *code = GetLastError();
        free(full);
        full = NULL;
    }
    free(wide);
    return full;
}

/* LoadLibraryExW with the library's own directory first in the search for
 * its dependencies. */
static HMODULE ${lib}_dyn_open_(const char *path, char *err, size_t errlen) {
    HMODULE lib = NULL;
    DWORD code;
    WCHAR *full = ${lib}_dyn_wide_(path, &code);
    if (full) {
        lib = LoadLibraryExW(full, NULL, LOAD_WITH_ALTERED_SEARCH_PATH);
        if (!lib)
            code = GetLastError();
        free(full);
    }
    if (lib)
        return lib;
    if (code == 0)
        ${lib}_dyn_say_(err, errlen, "${lib}_dyn_load: %s is not valid UTF-8", path);
    else
        ${lib}_dyn_os_error_(err, errlen, path, code);
    return NULL;
}

static void ${lib}_dyn_close_(HMODULE lib) {
    FreeLibrary(lib);
}

static int ${lib}_dyn_resolve_(HMODULE lib, const char *name, void *entry) {
    FARPROC f = GetProcAddress(lib, name);
    if (!f)
        return 0;
    memcpy(entry, &f, sizeof f);
    return 1;
}

#else

typedef void *${lib}_dyn_library_;

static int ${lib}_dyn_busy_;

static void ${lib}_dyn_lock_(void) {
    while (__atomic_exchange_n(&${lib}_dyn_busy_, 1, __ATOMIC_ACQUIRE) != 0)
        sched_yield();
}

static void ${lib}_dyn_unlock_(void) {
    __atomic_store_n(&${lib}_dyn_busy_, 0, __ATOMIC_RELEASE);
}

/* RTLD_LOCAL keeps the library's symbols out of the process's global scope,
 * where another weida library would meet them. */
static void *${lib}_dyn_open_(const char *path, char *err, size_t errlen) {
    void *lib = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    if (!lib) {
        const char *why = dlerror();
        if (why)
            ${lib}_dyn_say_(err, errlen, "${lib}_dyn_load: %s", why);
        else
            ${lib}_dyn_say_(err, errlen, "${lib}_dyn_load: cannot load %s", path);
    }
    return lib;
}

static void ${lib}_dyn_close_(void *lib) {
    dlclose(lib);
}

static int ${lib}_dyn_resolve_(void *lib, const char *name, void *entry) {
    void *f = dlsym(lib, name);
    if (!f)
        return 0;
    memcpy(entry, &f, sizeof f);
    return 1;
}

#endif

/* The library the table was filled from, NULL before. */
static ${lib}_dyn_library_ ${lib}_dyn_held_;

int ${lib}_dyn_load(const char *path, char *err, size_t errlen) {
    ${lib}_dyn_table table;
    ${lib}_dyn_library_ lib;
    const char *found;
    size_t i;
    int rc = -1;

    if (err && errlen > 0)
        err[0] = '\\0';
    if (!path) {
        ${lib}_dyn_say_(err, errlen, "${lib}_dyn_load: the path is NULL");
        return -1;
    }
    ${lib}_dyn_lock_();
    lib = ${lib}_dyn_open_(path, err, errlen);
    if (!lib)
        goto out;
    if (${lib}_dyn_held_) {
        /* The loader returns the instance it has for a file it loaded. */
        if (lib == ${lib}_dyn_held_)
            rc = 0;
        else
            ${lib}_dyn_say_(err, errlen,
                "${lib}_dyn_load: %s is not the library this stub already loaded", path);
        ${lib}_dyn_close_(lib);
        goto out;
    }
    memset(&table, 0, sizeof table);
    for (i = 0; i < sizeof ${lib}_dyn_entries_ / sizeof ${lib}_dyn_entries_[0]; i++) {
        const char *name = ${lib}_dyn_entries_[i].name;
        if (!${lib}_dyn_resolve_(lib, name, (char *)&table + ${lib}_dyn_entries_[i].offset)) {
            ${lib}_dyn_say_(err, errlen, "${lib}_dyn_load: %s has no function %s", path, name);
            ${lib}_dyn_close_(lib);
            goto out;
        }
    }
    found = table.${lib}_version();
    if (!found || strcmp(found, ${LIB}_DYN_EXPECTED_VERSION) != 0) {
        ${lib}_dyn_say_(err, errlen,
            "${lib}_dyn_load: %s reports version %s, but this program expects %s", path,
            found ? found : "(none)", ${LIB}_DYN_EXPECTED_VERSION);
        ${lib}_dyn_close_(lib);
        goto out;
    }
    ${lib}_dyn = table;
    ${lib}_dyn_held_ = lib;
    rc = 0;
out:
    ${lib}_dyn_unlock_();
    return rc;
}

const char *${lib}_dyn_version(void) {
    const char *version = NULL;
    ${lib}_dyn_lock_();
    if (${lib}_dyn_held_)
        version = ${lib}_dyn.${lib}_version();
    ${lib}_dyn_unlock_();
    return version;
}
"""
)


def generate(header_path: str) -> Tuple[str, str]:
    header = os.path.basename(header_path)
    if not header.endswith(".h"):
        fail(f"{header_path}: not a .h file")
    lib = header[: -len(".h")]
    with open(header_path, encoding="utf-8") as f:
        text = f.read()
    funcs = functions(header_path, text, lib)
    names = {
        "lib": lib,
        "LIB": lib.upper(),
        "header": header,
        "generator": GENERATOR,
        "members": "\n".join(member(f) for f in funcs),
        "macros": "\n".join(f"#define {f.name} ({lib}_dyn.{f.name})" for f in funcs),
        "entries": "\n".join(
            f'    {{"{f.name}", offsetof({lib}_dyn_table, {f.name})}},' for f in funcs
        ),
    }
    return HEADER.substitute(names), SOURCE.substitute(names)


def main(argv: List[str]) -> int:
    verify = bool(argv) and argv[0] == "--verify"
    if verify:
        argv = argv[1:]
    if len(argv) != 3:
        sys.stderr.write(__doc__.split("\n\n")[1] + "\n")
        return 2
    header_path, stub_header, stub_source = argv
    outputs = zip((stub_header, stub_source), generate(header_path))
    stale = False
    for path, content in outputs:
        if verify:
            try:
                with open(path, encoding="utf-8", newline="") as f:
                    current = f.read()
            except FileNotFoundError:
                current = None
            if current != content:
                sys.stderr.write(
                    f"stale: {path} is not what {header_path} generates; run header.sh\n"
                )
                stale = True
        else:
            with open(path, "w", encoding="utf-8", newline="\n") as f:
                f.write(content)
    return 1 if stale else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
