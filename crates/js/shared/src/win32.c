/*
 * Loading on Windows. An addon links node.lib (imports from node.exe)
 * delay-loaded (/DELAYLOAD:node.exe, build.ps1), and this hook binds node.exe
 * to the executable that loaded the addon, because node.exe, bun.exe and
 * deno.exe each export Node-API; without it, Bun calls into a foreign
 * node.exe and crashes (oven-sh/bun#13566). The addon's library is no import:
 * the loader stub opens it by path (load.c). Only build.ps1 compiles this
 * file.
 */
#include "shared.h"

#include <delayimp.h>
#include <string.h>

static FARPROC WINAPI delay_hook(unsigned notify, PDelayLoadInfo info) {
    if (notify == dliNotePreLoadLibrary && _stricmp(info->szDll, "node.exe") == 0)
        return (FARPROC)GetModuleHandleW(NULL);
    return NULL;
}

const PfnDliHook __pfnDliNotifyHook2 = delay_hook;
