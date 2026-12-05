// The Node-API addon (src/addon.c) of this platform, from
// prebuilds/<platform>-<arch>/ (build.sh writes it there), loaded the one
// way Node, Bun and Deno all accept from an ES module, and the library it
// opened before anything else ran: libweida_full of weida-native-full when
// that is installed at this version, else the libweida_mqtt beside the addon
// (lib/shared/load.js).
import { loadAddon } from "./shared/load.js";

const { native, libraryPath } = loadAddon(import.meta.url, "weida_mqtt");

export { libraryPath };
export default native;
